package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

type localDriver struct{}
type pipeDB struct {
	dead bool
	p    *exec.Cmd
	w    io.WriteCloser
	enc  *json.Encoder
	dec  *json.Decoder
}

func init() { sql.Register("localcheck", localDriver{}) }
func (localDriver) Open(file string) (driver.Conn, error) {
	p := exec.Command("python", "-u", "src/bridge.py", file)
	p.Stderr = os.Stderr
	w, e := p.StdinPipe()
	if e != nil {
		return nil, e
	}
	r, e := p.StdoutPipe()
	if e != nil {
		return nil, e
	}
	if e = p.Start(); e != nil {
		return nil, e
	}
	return &pipeDB{false, p, w, json.NewEncoder(w), json.NewDecoder(r)}, nil
}
func (p *pipeDB) IsValid() bool                         { return !p.dead }
func (p *pipeDB) Close() error                          { p.w.Close(); return p.p.Wait() }
func (p *pipeDB) Prepare(q string) (driver.Stmt, error) { return nil, errors.New("use direct queries") }
func (p *pipeDB) Begin() (driver.Tx, error)             { _, e := p.Exec("BEGIN IMMEDIATE", nil); return p, e }
func (p *pipeDB) Commit() error                         { _, e := p.Exec("COMMIT", nil); return e }
func (p *pipeDB) Rollback() error                       { _, e := p.Exec("ROLLBACK", nil); return e }

type records struct {
	data [][]any
	cols []string
}

func (r *records) Columns() []string { return r.cols }
func (r *records) Close() error      { return nil }
func (r *records) Next(dest []driver.Value) error {
	if len(r.data) == 0 {
		return io.EOF
	}
	for i, v := range r.data[0] {
		if n, ok := v.(float64); ok {
			v = int64(n)
		}
		dest[i] = v
	}
	r.data = r.data[1:]
	return nil
}
func (p *pipeDB) rpc(q string, a []driver.Value) (int64, *records, error) {
	if e := p.enc.Encode([]any{q, a}); e != nil {
		return 0, nil, e
	}
	var n int64
	var msg string
	r := &records{}
	out := [3]any{&n, &r.data, &msg}
	if e := p.dec.Decode(&out); e != nil {
		return 0, nil, e
	}
	if msg != "" {
		return 0, nil, fmt.Errorf("%s: %.90s", msg, q)
	}
	if len(r.data) > 0 {
		r.cols = make([]string, len(r.data[0]))
	}
	return n, r, nil
}
func (p *pipeDB) Exec(q string, a []driver.Value) (driver.Result, error) {
	n, _, e := p.rpc(q, a)
	return driver.RowsAffected(n), e
}
func (p *pipeDB) Query(q string, a []driver.Value) (driver.Rows, error) {
	_, r, e := p.rpc(q, a)
	return r, e
}

// Cancel an overdue local query by closing this dedicated bridge.
func (p *pipeDB) call(ctx context.Context, q string, args []driver.NamedValue) (int64, *records, error) {
	a := make([]driver.Value, len(args))
	for i, v := range args {
		a[i] = v.Value
	}
	done := make(chan struct{})
	if ctx.Done() != nil {
		exited := make(chan struct{})
		defer func() { close(done); <-exited }()
		go func() {
			defer close(exited)
			select {
			case <-ctx.Done():
				p.dead = true
				p.p.Process.Kill()
			case <-done:
			}
		}()
	}
	return p.rpc(strings.TrimSpace(q), a)
}
func (p *pipeDB) ExecContext(c context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	n, _, e := p.call(c, q, a)
	return driver.RowsAffected(n), e
}
func (p *pipeDB) QueryContext(c context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	_, r, e := p.call(c, q, a)
	return r, e
}
