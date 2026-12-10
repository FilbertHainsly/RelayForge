package httpapi

import (
	"bytes"
	"crypto/hmac"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"relayforge/internal/delivery"
	"relayforge/internal/queue"
	"strconv"
	"strings"
	"time"
)

//go:embed static/index.html
var assets embed.FS

type API struct {
	Store         *queue.Store
	Token, Secret string
	Targets       map[string]string
	Demo          bool
}

func jsonResponse(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, code int, msg string) {
	jsonResponse(w, code, map[string]string{"error": msg})
}
func (a API) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.Token)) {
			fail(w, 401, "invalid bearer token")
			return
		}
		next(w, r)
	}
}
func (a API) Routes() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		b, _ := assets.ReadFile("static/index.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(b)
	})
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { jsonResponse(w, 200, map[string]string{"status": "ok"}) })
	m.HandleFunc("POST /api/v1/jobs", a.auth(a.enqueue))
	m.HandleFunc("GET /api/v1/jobs", a.auth(a.list))
	m.HandleFunc("GET /api/v1/jobs/{id}", a.auth(a.get))
	m.HandleFunc("POST /api/v1/jobs/{id}/replay", a.auth(a.replay))
	m.HandleFunc("GET /api/v1/metrics", a.auth(a.metrics))
	m.HandleFunc("GET /api/v1/targets", a.auth(func(w http.ResponseWriter, r *http.Request) {
		names := []string{}
		for k := range a.Targets {
			names = append(names, k)
		}
		jsonResponse(w, 200, names)
	}))
	if a.Demo {
		m.HandleFunc("POST /demo/receiver", a.demoReceiver)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		m.ServeHTTP(w, r)
	})
}
func (a API) enqueue(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) == 0 || len(key) > 128 {
		fail(w, 400, "Idempotency-Key required (1–128 characters)")
		return
	}
	var input struct {
		Target  string          `json:"target"`
		Payload json.RawMessage `json:"payload"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&input); err != nil {
		var size *http.MaxBytesError
		if errors.As(err, &size) {
			fail(w, 413, "request too large")
			return
		}
		fail(w, 400, "invalid request JSON")
		return
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		fail(w, 400, "expected one JSON object")
		return
	}
	if _, ok := a.Targets[input.Target]; !ok {
		fail(w, 400, "unknown target")
		return
	}
	if len(input.Payload) == 0 || bytes.Equal(input.Payload, []byte("null")) {
		fail(w, 400, "non-null payload required")
		return
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, input.Payload); err != nil {
		fail(w, 400, "invalid payload")
		return
	}
	j, created, err := a.Store.Enqueue(key, input.Target, compact.Bytes(), time.Now().UTC())
	if err != nil {
		storeError(w, err)
		return
	}
	code := 200
	if created {
		code = 202
	}
	w.Header().Set("Location", "/api/v1/jobs/"+j.ID)
	jsonResponse(w, code, j)
}
func (a API) list(w http.ResponseWriter, r *http.Request) {
	jobs := a.Store.List()
	status := r.URL.Query().Get("status")
	if status != "" && status != "pending" && status != "running" && status != "delivered" && status != "dead" {
		fail(w, 400, "invalid status")
		return
	}
	limit, offset := 50, 0
	for key, p := range map[string]*int{"limit": &limit, "offset": &offset} {
		if v := r.URL.Query().Get(key); v != "" {
			n, e := strconv.Atoi(v)
			if e != nil || n < 0 || (key == "limit" && (n < 1 || n > 200)) {
				fail(w, 400, "invalid pagination")
				return
			}
			*p = n
		}
	}
	filtered := []queue.Job{}
	for _, j := range jobs {
		if status == "" || string(j.Status) == status {
			filtered = append(filtered, j)
		}
	}
	total := len(filtered)
	if offset > total {
		offset = total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	jsonResponse(w, 200, map[string]any{"jobs": filtered[offset:end], "total": total, "limit": limit, "offset": offset})
}
func (a API) get(w http.ResponseWriter, r *http.Request) {
	j, e := a.Store.Get(r.PathValue("id"))
	if e != nil {
		storeError(w, e)
		return
	}
	jsonResponse(w, 200, j)
}
func (a API) replay(w http.ResponseWriter, r *http.Request) {
	j, e := a.Store.Replay(r.PathValue("id"), time.Now().UTC())
	if e != nil {
		storeError(w, e)
		return
	}
	jsonResponse(w, 202, j)
}
func storeError(w http.ResponseWriter, e error) {
	switch {
	case errors.Is(e, queue.ErrNotFound):
		fail(w, 404, e.Error())
	case errors.Is(e, queue.ErrConflict), errors.Is(e, queue.ErrState):
		fail(w, 409, e.Error())
	case errors.Is(e, queue.ErrFull):
		fail(w, 503, e.Error())
	default:
		fail(w, 500, "queue storage failure")
	}
}
func (a API) metrics(w http.ResponseWriter, r *http.Request) {
	counts := map[string]int{"pending": 0, "running": 0, "delivered": 0, "dead": 0, "total": 0, "attempts": 0}
	for _, j := range a.Store.List() {
		counts[string(j.Status)]++
		counts["total"]++
		counts["attempts"] += j.TotalAttempts
	}
	jsonResponse(w, 200, counts)
}
func (a API) demoReceiver(w http.ResponseWriter, r *http.Request) {
	b, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if e != nil {
		fail(w, 400, "invalid body")
		return
	}
	ts := r.Header.Get("X-Webhook-Timestamp")
	n, e := strconv.ParseInt(ts, 10, 64)
	if e != nil || n < time.Now().Unix()-300 || n > time.Now().Unix()+300 || !hmac.Equal([]byte(r.Header.Get("X-Webhook-Signature")), []byte(delivery.Signature(a.Secret, ts, b))) {
		fail(w, 401, "invalid signature or timestamp")
		return
	}
	var payload struct {
		Mode string `json:"mode"`
	}
	_ = json.Unmarshal(b, &payload)
	attempt, _ := strconv.Atoi(r.Header.Get("X-Webhook-Attempt"))
	switch {
	case payload.Mode == "permanent":
		fail(w, 422, "simulated permanent failure")
	case payload.Mode == "always_fail" || (payload.Mode == "flaky" && attempt <= 2):
		fail(w, 503, "simulated transient failure")
	default:
		jsonResponse(w, 200, map[string]string{"received": fmt.Sprint(r.Header.Get("X-Webhook-ID"))})
	}
}
