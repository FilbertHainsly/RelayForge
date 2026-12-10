package delivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"relayforge/internal/queue"
	"strconv"
	"sync"
	"time"
)

type Config struct {
	Workers, MaxAttempts               int
	BaseDelay, MaxDelay, Poll, Timeout time.Duration
	Secret                             string
	Targets                            map[string]string
}
type Engine struct {
	Store  *queue.Store
	Config Config
	Client *http.Client
	Log    *slog.Logger
}

func New(s *queue.Store, c Config, log *slog.Logger) *Engine {
	return &Engine{Store: s, Config: c, Log: log, Client: &http.Client{Timeout: c.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}
func Signature(secret, timestamp string, payload []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(timestamp + "."))
	m.Write(payload)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}
func (e *Engine) send(ctx context.Context, j queue.Job) (int, string, bool) {
	url, ok := e.Config.Targets[j.Target]
	if !ok {
		return 0, "target not configured", false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(j.Payload))
	if err != nil {
		return 0, "invalid target configuration", false
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-ID", j.ID)
	req.Header.Set("X-Webhook-Timestamp", ts)
	req.Header.Set("X-Webhook-Signature", Signature(e.Config.Secret, ts, j.Payload))
	req.Header.Set("X-Webhook-Attempt", strconv.Itoa(j.TotalAttempts))
	res, err := e.Client.Do(req)
	if err != nil {
		return 0, "network or timeout error", true
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	code := res.StatusCode
	if code >= 200 && code < 300 {
		return code, "", false
	}
	return code, fmt.Sprintf("receiver returned HTTP %d", code), code == 408 || code == 425 || code == 429 || code >= 500
}
func Backoff(base, cap time.Duration, attempt int) time.Duration {
	if base >= cap {
		return cap
	}
	d := base
	for i := 1; i < attempt; i++ {
		if d >= cap/2 {
			return cap
		}
		d *= 2
	}
	return d
}
func (e *Engine) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < e.Config.Workers; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); e.loop(ctx) }()
	}
	wg.Wait()
}
func (e *Engine) loop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		j, ok, err := e.Store.Claim(time.Now().UTC())
		if err != nil {
			e.Log.Error("claim failed", "error", err)
		}
		if err != nil || !ok {
			select {
			case <-ctx.Done():
				return
			case <-time.After(e.Config.Poll):
				continue
			}
		}
		code, msg, retry := e.send(ctx, j)
		now := time.Now().UTC()
		status := queue.Delivered
		var next time.Time
		if msg != "" {
			status = queue.Dead
			if (retry && j.Attempts < e.Config.MaxAttempts) || ctx.Err() != nil {
				status = queue.Pending
				d := Backoff(e.Config.BaseDelay, e.Config.MaxDelay, j.Attempts)
				if d > 1 {
					d = d/2 + time.Duration(rand.Int64N(int64(d-d/2)+1))
				}
				next = now.Add(d)
			}
		} // Retry state write on transient storage errors; never send again before recording outcome.
		for {
			err = e.Store.Finish(j.ID, j.Lease, status, next, code, msg, now)
			if err == nil {
				break
			}
			e.Log.Error("finish failed", "job", j.ID, "error", err)
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
		e.Log.Info("delivery outcome", "job", j.ID, "status", status, "attempt", j.TotalAttempts, "http_status", code)
	}
}
