package delivery

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"relayforge/internal/queue"
	"sync/atomic"
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	for i, w := range []time.Duration{2, 4, 8, 10, 10} {
		if got := Backoff(2*time.Second, 10*time.Second, i+1); got != w*time.Second {
			t.Fatalf("attempt %d: %v", i+1, got)
		}
	}
}
func TestWorkerRetryAndSignature(t *testing.T) {
	var n atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.Header.Get("X-Webhook-Signature") != Signature("test", r.Header.Get("X-Webhook-Timestamp"), b) {
			t.Error("bad signature")
		}
		if n.Add(1) < 3 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	s, _ := queue.Open(filepath.Join(t.TempDir(), "q.json"), 100)
	j, _, _ := s.Enqueue("k", "receiver", []byte(`{}`), time.Now())
	c := Config{Workers: 3, MaxAttempts: 4, BaseDelay: 10 * time.Millisecond, MaxDelay: 40 * time.Millisecond, Poll: 5 * time.Millisecond, Timeout: time.Second, Secret: "test", Targets: map[string]string{"receiver": server.URL}}
	e := New(s, c, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); e.Run(ctx) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		got, _ := s.Get(j.ID)
		if got.Status == queue.Delivered {
			if got.Attempts != 3 || n.Load() != 3 {
				t.Fatal(got)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("delivery timed out")
}
func TestPermanentAndRedirect(t *testing.T) {
	var redirected atomic.Int32
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer dest.Close()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, dest.URL, 307) }))
	defer src.Close()
	e := New(nil, Config{Timeout: time.Second, Targets: map[string]string{"receiver": src.URL}}, slog.Default())
	code, _, retry := e.send(context.Background(), queue.Job{Target: "receiver"})
	if code != 307 || retry || redirected.Load() != 0 {
		t.Fatal(code, retry)
	}
}
