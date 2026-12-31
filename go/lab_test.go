package main

import (
	"os"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	var x []int64
	if p95(x) != -1 {
		t.Fatal("empty")
	}
	for i := 20; i > 0; i-- {
		x = append(x, int64(i)*1e6)
	}
	if p95(x) != 19 {
		t.Fatal("nearest rank")
	}
}
func TestFixedSchedule(t *testing.T) {
	old := c
	defer func() { c = old }()
	c = config{N: 203, B: 100, Path: "C", Seed: 20261230, RPS: 1, Dir: t.TempDir()}
	makePlan()
	for _, f := range []string{"input.csv", "expected.csv"} {
		must(os.WriteFile(file(f), []byte("a"), 0600))
	}
	initial := digest()
	makePlan()
	if digest() != initial {
		t.Fatal("nondeterministic")
	}
	hot, writes := 0, 0
	for i, r := range ints("plan.csv")[:100] {
		if r[0] != i || r[1]%2 != 1 || r[1] > 405 {
			t.Fatal("plan")
		}
		if r[1] <= 81 {
			hot++
		}
		writes += r[2]
	}
	if hot != 80 || writes != 20 {
		t.Fatal(hot, writes)
	}
	must(os.WriteFile(file("expected.csv"), []byte("b"), 0600))
	if initial == digest() {
		t.Fatal("tamper missed")
	}
}
func TestDeadline(t *testing.T) {
	s := query(nil, sample{}, time.Now().Add(-3*time.Second))
	if s.Status != "QUEUE_TIMEOUT" {
		t.Fatal(s)
	}
}
func TestKeyAndCommit(t *testing.T) {
	if req(5) == req(7) || !isUnknown(errCommit("unknown commit: EOF")) || isUnknown(errCommit("EOF")) {
		t.Fatal("identity or error classification")
	}
}

type errCommit string

func (e errCommit) Error() string { return string(e) }

func TestTargetChunk(t *testing.T) {
	for _, tc := range []struct{ rows, batch, want int }{
		{203, 100, 1},
		{100000, 100, 499},
		{100000, 1000, 49},
	} {
		if got := targetChunk(tc.rows, tc.batch); got != tc.want {
			t.Errorf("targetChunk(%d, %d) = %d, want %d", tc.rows, tc.batch, got, tc.want)
		}
	}
}
