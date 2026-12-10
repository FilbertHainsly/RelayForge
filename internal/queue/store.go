package queue

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type Status string

const (
	Pending   Status = "pending"
	Running   Status = "running"
	Delivered Status = "delivered"
	Dead      Status = "dead"
)

var (
	ErrNotFound = errors.New("job not found")
	ErrConflict = errors.New("idempotency key already used with different payload")
	ErrState    = errors.New("job cannot be changed in current state")
	ErrFull     = errors.New("queue capacity reached")
)

type Job struct {
	ID            string          `json:"id"`
	Key           string          `json:"idempotency_key"`
	Target        string          `json:"target"`
	Payload       json.RawMessage `json:"payload"`
	Status        Status          `json:"status"`
	Attempts      int             `json:"attempts"`
	TotalAttempts int             `json:"total_attempts"`
	Next          time.Time       `json:"next_attempt_at"`
	Created       time.Time       `json:"created_at"`
	Updated       time.Time       `json:"updated_at"`
	LastError     string          `json:"last_error,omitempty"`
	LastHTTP      int             `json:"last_http_status,omitempty"`
	Lease         string          `json:"-"`
}
type Store struct {
	mu       sync.Mutex
	path     string
	jobs     map[string]Job
	capacity int
}

func id() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
func Open(path string, capacity int) (*Store, error) {
	if capacity < 1 {
		return nil, errors.New("capacity must be positive")
	}
	s := &Store{path: path, jobs: map[string]Job{}, capacity: capacity}
	b, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(b, &s.jobs); err != nil {
			return nil, fmt.Errorf("read queue: %w", err)
		}
		if s.jobs == nil {
			return nil, errors.New("invalid queue snapshot")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	// Single-process ownership: any running job is from a previous interrupted process.
	changed := false
	now := time.Now().UTC()
	for k, j := range s.jobs {
		if j.Status == Running {
			j.Status = Pending
			j.Next = now
			j.Updated = now
			j.LastError = "recovered interrupted delivery"
			s.jobs[k] = j
			changed = true
		}
	}
	if changed {
		if err = s.persist(s.jobs); err != nil {
			return nil, err
		}
	}
	return s, nil
}
func (s *Store) persist(jobs map[string]Job) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0700); err != nil {
		return err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(jobs); err != nil {
		return err
	}
	b := buf.Bytes()
	f, err := os.CreateTemp(filepath.Dir(s.path), ".queue-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), s.path); err != nil {
		return err
	} // best-effort directory sync after atomic replacement (platform-dependent)
	if d, e := os.Open(filepath.Dir(s.path)); e == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
func (s *Store) commit(j Job) error {
	m := make(map[string]Job, len(s.jobs)+1)
	for k, v := range s.jobs {
		m[k] = v
	}
	m[j.ID] = j
	if err := s.persist(m); err != nil {
		return err
	}
	s.jobs = m
	return nil
}
func (s *Store) Enqueue(key, target string, payload json.RawMessage, now time.Time) (Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.Key == key {
			if j.Target != target || string(j.Payload) != string(payload) {
				return Job{}, false, ErrConflict
			}
			return clone(j), false, nil
		}
	}
	if len(s.jobs) >= s.capacity {
		return Job{}, false, ErrFull
	}
	j := Job{ID: id(), Key: key, Target: target, Payload: append(json.RawMessage(nil), payload...), Status: Pending, Next: now, Created: now, Updated: now}
	if err := s.commit(j); err != nil {
		return Job{}, false, err
	}
	return clone(j), true, nil
}
func clone(j Job) Job { j.Payload = append(json.RawMessage(nil), j.Payload...); return j }
func (s *Store) Claim(now time.Time) (Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best Job
	for _, j := range s.jobs {
		if j.Status == Pending && !j.Next.After(now) && (best.ID == "" || j.Next.Before(best.Next) || (j.Next.Equal(best.Next) && j.ID < best.ID)) {
			best = j
		}
	}
	if best.ID == "" {
		return Job{}, false, nil
	}
	best.Status = Running
	best.Lease = id()
	best.Attempts++
	best.TotalAttempts++
	best.Updated = now
	if err := s.commit(best); err != nil {
		return Job{}, false, err
	}
	return clone(best), true, nil
}
func (s *Store) Finish(id, lease string, status Status, next time.Time, httpCode int, msg string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return ErrNotFound
	}
	if j.Status != Running || j.Lease != lease || lease == "" {
		return ErrState
	}
	if status != Pending && status != Delivered && status != Dead {
		return ErrState
	}
	j.Status = status
	j.Lease = ""
	j.Next = next
	j.LastHTTP = httpCode
	j.LastError = msg
	j.Updated = now
	return s.commit(j)
}
func (s *Store) Replay(id string, now time.Time) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	if j.Status != Dead {
		return Job{}, ErrState
	}
	j.Status = Pending
	j.Attempts = 0
	j.Next = now
	j.Updated = now
	j.LastError = ""
	j.LastHTTP = 0
	if err := s.commit(j); err != nil {
		return Job{}, err
	}
	return clone(j), nil
}
func (s *Store) Get(id string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return clone(j), nil
}
func (s *Store) List() []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		j = clone(j)
		j.Payload = nil
		out = append(out, j)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Created.Equal(out[j].Created) {
			return out[i].ID < out[j].ID
		}
		return out[i].Created.After(out[j].Created)
	})
	return out
}
