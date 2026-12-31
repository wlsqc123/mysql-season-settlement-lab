package main

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"time"
)

func makePlan() {
	f, e := os.Create(file("plan.csv"))
	must(e)
	defer f.Close()
	w := bufio.NewWriter(f)
	rng := rand.New(rand.NewSource(int64(c.Seed)))
	hot := (c.N + 4) / 5
	if c.N > 0 {
		for i := 0; i < c.RPS*(c.Warm+c.Base+c.Tail+180); {
			order := rng.Perm(100)
			for _, x := range order {
				write := 0
				if x >= 80 {
					write = 1
				}
				j := rng.Intn(hot)
				if x%5 == 0 && c.N > hot {
					j = hot + rng.Intn(c.N-hot)
				}
				fmt.Fprintf(w, "%d,%d,%d\n", i, j*2+1, write)
				i++
			}
		}
	}
	must(w.Flush())
}

type sample struct {
	Begun, Updated                  int64
	ID, G, W                        int
	Due, Sent, Start, Acquired, End int64
	Status                          string
}
type traffic struct {
	start time.Time
	stop  chan struct{}
	done  chan []sample
}

func query(d *sql.DB, s sample, zero time.Time) sample {
	s.Start = time.Since(zero).Nanoseconds()
	if s.Start-s.Due >= 2e9 {
		s.Status = "QUEUE_TIMEOUT"
		s.End = s.Start
		return s
	}
	req, cancel := context.WithDeadline(ctx, zero.Add(time.Duration(s.Due)+2*time.Second))
	defer cancel()
	cn, e := d.Conn(req)
	s.Acquired = time.Since(zero).Nanoseconds()
	if e == nil {
		defer cn.Close()
		if s.W == 1 {
			var r sql.Result
			const update = "UPDATE st_activity SET counter=counter+1 WHERE gid=?"
			if c.Engine == "mysql" && os.Getenv("SETTLE_TRACE") == "split" {
				var tx *sql.Tx
				tx, e = cn.BeginTx(req, nil)
				s.Begun = time.Since(zero).Nanoseconds()
				if e == nil {
					r, e = tx.ExecContext(req, update, s.G)
					s.Updated = time.Since(zero).Nanoseconds()
					if e == nil {
						e = tx.Commit()
					} else {
						_ = tx.Rollback()
					}
				}
			} else {
				r, e = cn.ExecContext(req, update, s.G)
			}
			if e == nil {
				n, err := r.RowsAffected()
				if err != nil || n != 1 {
					e = fmt.Errorf("write lost")
				}
			}
		} else {
			var a, r int
			e = cn.QueryRowContext(req, "SELECT amount,rnk FROM "+table()+" t JOIN st_publication p ON p.active_run=t.run_id WHERE p.season=0 AND t.gid=?", s.G).Scan(&a, &r)
			if a != 10 || r != s.G {
				e = fmt.Errorf("read mismatch")
			}
		}
	}
	s.End = time.Since(zero).Nanoseconds()
	s.Status = "OK"
	if e != nil {
		s.Status = "ERROR"
	}
	if s.End-s.Due > 2e9 {
		s.Status = "TIMEOUT"
	}
	return s
}
func load() *traffic {
	plan := ints("plan.csv")
	if c.RPS == 0 || c.N == 0 {
		return nil
	}
	d := openDB(false, c.Workers)
	var conns []*sql.Conn
	for i := 0; i < c.Workers; i++ {
		cn, e := d.Conn(ctx)
		must(e)
		conns = append(conns, cn)
	}
	for _, cn := range conns {
		must(cn.Close())
	}
	t := &traffic{time.Now(), make(chan struct{}), make(chan []sample, 1)}
	capQ := 2 * c.RPS
	if capQ < c.Workers {
		capQ = c.Workers
	}
	jobs := make(chan sample, capQ)
	out := make(chan sample, capQ)
	var wg sync.WaitGroup
	for i := 0; i < c.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := range jobs {
				out <- query(d, s, t.start)
			}
		}()
	}
	go func() {
		var all []sample
		for s := range out {
			all = append(all, s)
		}
		t.done <- all
	}()
	go func() {
		defer func() { close(jobs); wg.Wait(); d.Close(); close(out) }()
		for _, row := range plan {
			due := int64(row[0]) * 1e9 / int64(c.RPS)
			left := time.Until(t.start.Add(time.Duration(due)))
			if left > 0 {
				select {
				case <-t.stop:
					return
				case <-time.After(left):
				}
			}
			select {
			case <-t.stop:
				return
			default:
			}
			s := sample{ID: row[0], G: row[1], W: row[2], Due: due, Sent: time.Since(t.start).Nanoseconds()}
			select {
			case jobs <- s:
			default:
				s.Status = "QUEUE_FULL"
				s.End = s.Sent
				out <- s
			}
		}
	}()
	return t
}
func p95(x []int64) float64 {
	if len(x) == 0 {
		return -1
	}
	sort.Slice(x, func(i, j int) bool { return x[i] < x[j] })
	return float64(x[(len(x)*95+99)/100-1]) / 1e6
}
func (t *traffic) finish(start, end time.Time) map[string]any {
	if t == nil {
		return nil
	}
	close(t.stop)
	all := <-t.done
	f, e := os.Create(file("requests.csv"))
	must(e)
	defer f.Close()
	w := bufio.NewWriter(f)
	fmt.Fprintln(w, "id,gid,write,phase,due_ns,sent_ns,start_ns,acquired_ns,end_ns,status,begun_ns,updated_ns")
	v := map[string][]int64{}
	counts := map[int]int{}
	bad := 0
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })
	for i, s := range all {
		assert(i == s.ID, "sequence gap")
		phase := "warm"
		if s.Due >= int64(c.Warm)*1e9 {
			phase = "base"
		}
		if s.Due >= start.Sub(t.start).Nanoseconds() {
			phase = "run"
		}
		if s.Due >= end.Sub(t.start).Nanoseconds() {
			phase = "tail"
		}
		fmt.Fprintf(w, "%d,%d,%d,%s,%d,%d,%d,%d,%d,%s,%d,%d\n", s.ID, s.G, s.W, phase, s.Due, s.Sent, s.Start, s.Acquired, s.End, s.Status, s.Begun, s.Updated)
		if s.Status != "OK" {
			bad++
			continue
		}
		if s.W == 1 {
			counts[s.G]++
		}
		key := fmt.Sprintf("%s_%d", phase, s.W)
		v[key] = append(v[key], s.End-s.Due)
	}
	must(w.Flush())
	m := map[string]any{"requests": len(all), "errors": bad}
	for k, x := range v {
		m[k+"_n"] = len(x)
		m[k+"_p95_ms"] = p95(x)
	}
	save("traffic.json", m)
	assert(len(all) < c.RPS*(c.Warm+c.Base+c.Tail+180), "schedule exhausted")
	if bad > 0 {
		return m
	}
	rows, e := db.Query("SELECT gid,counter FROM st_activity WHERE counter<>0")
	must(e)
	defer rows.Close()
	for rows.Next() {
		var g, n int
		must(rows.Scan(&g, &n))
		assert(counts[g] == n, "activity mismatch")
		delete(counts, g)
	}
	must(rows.Err())
	assert(len(counts) == 0, "lost counter")
	return m
}
