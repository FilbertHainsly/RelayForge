package httpapi

import (
	"net/http/httptest"
	"path/filepath"
	"relayforge/internal/queue"
	"strings"
	"testing"
)

func TestAPI(t *testing.T) {
	s, _ := queue.Open(filepath.Join(t.TempDir(), "q.json"), 10)
	h := API{Store: s, Token: "token", Targets: map[string]string{"receiver": "http://localhost"}}.Routes()
	request := func(method, path, body, key, token string) int {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	cases := []struct {
		method, path, body, key, token string
		code                           int
	}{{"GET", "/api/v1/jobs", "", "", "wrong", 401}, {"POST", "/api/v1/jobs", `{"target":"receiver","payload":{"x": 1}}`, "k", "token", 202}, {"POST", "/api/v1/jobs", `{"target":"receiver","payload":{"x":1}}`, "k", "token", 200}, {"POST", "/api/v1/jobs", `{"target":"receiver","payload":{"x":2}}`, "k", "token", 409}, {"POST", "/api/v1/jobs", `{"target":"https://other","payload":{}}`, "b", "token", 400}, {"GET", "/api/v1/jobs?limit=999", "", "", "token", 400}, {"GET", "/api/v1/metrics", "", "", "token", 200}, {"GET", "/healthz", "", "", "", 200}}
	for _, c := range cases {
		if got := request(c.method, c.path, c.body, c.key, c.token); got != c.code {
			t.Errorf("%s %s: got %d want %d", c.method, c.path, got, c.code)
		}
	}
}
