package queue

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func openTest(t *testing.T) *Store {
	t.Helper()
	s, e := Open(filepath.Join(t.TempDir(), "queue.json"), 100)
	if e != nil {
		t.Fatal(e)
	}
	return s
}
func TestIdempotency(t *testing.T) {
	s := openTest(t)
	now := time.Now()
	a, created, e := s.Enqueue("k", "receiver", []byte(`{"x":1}`), now)
	if e != nil || !created {
		t.Fatal(e)
	}
	b, created, e := s.Enqueue("k", "receiver", []byte(`{"x":1}`), now)
	if e != nil || created || a.ID != b.ID {
		t.Fatal("duplicate enqueue")
	}
	_, _, e = s.Enqueue("k", "receiver", []byte(`{"x":2}`), now)
	if !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
}
func TestConcurrentClaim(t *testing.T) {
	s := openTest(t)
	now := time.Now()
	_, _, _ = s.Enqueue("k", "receiver", []byte(`{}`), now)
	var count atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok, e := s.Claim(now)
			if e != nil {
				t.Error(e)
			}
			if ok {
				count.Add(1)
			}
		}()
	}
	wg.Wait()
	if count.Load() != 1 {
		t.Fatal(count.Load())
	}
}
func TestRecovery(t *testing.T) {
	s := openTest(t)
	now := time.Now()
	j, _, _ := s.Enqueue("k", "receiver", []byte(`{}`), now)
	_, _, _ = s.Claim(now)
	r, e := Open(s.path, 100)
	if e != nil {
		t.Fatal(e)
	}
	got, e := r.Get(j.ID)
	if e != nil || got.Status != Pending || got.Attempts != 1 {
		t.Fatalf("%+v %v", got, e)
	}
}
func TestReplayAndLease(t *testing.T) {
	s := openTest(t)
	now := time.Now()
	j, _, _ := s.Enqueue("k", "receiver", []byte(`{}`), now)
	c, _, _ := s.Claim(now)
	if e := s.Finish(j.ID, "bad", Dead, time.Time{}, 422, "bad", now); !errors.Is(e, ErrState) {
		t.Fatal(e)
	}
	if e := s.Finish(j.ID, c.Lease, Dead, time.Time{}, 422, "bad", now); e != nil {
		t.Fatal(e)
	}
	r, e := s.Replay(j.ID, now)
	if e != nil || r.Attempts != 0 || r.TotalAttempts != 1 || r.Status != Pending {
		t.Fatalf("%+v %v", r, e)
	}
}
func TestPersistenceFailure(t *testing.T) {
	s := openTest(t)
	s.path = filepath.Join(t.TempDir(), "queue.json")
	_, _, e := s.Enqueue("a", "receiver", []byte(`{}`), time.Now())
	if e != nil {
		t.Fatal(e)
	}
	s.path = filepath.Join(s.path, "child")
	_, _, e = s.Enqueue("b", "receiver", []byte(`{}`), time.Now())
	if e == nil || len(s.List()) != 1 {
		t.Fatal("failed write mutated memory")
	}
}
