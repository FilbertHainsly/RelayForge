package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"relayforge/internal/delivery"
	"relayforge/internal/httpapi"
	"relayforge/internal/queue"
	"strconv"
	"syscall"
	"time"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func number(k string, d, min, max int) int {
	v, e := strconv.Atoi(env(k, strconv.Itoa(d)))
	if e != nil || v < min || v > max {
		slog.Error("invalid environment variable", "key", k)
		os.Exit(1)
	}
	return v
}
func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	addr := env("ADDR", "127.0.0.1:8080")
	token := env("API_TOKEN", "dev-token")
	secret := env("WEBHOOK_SECRET", "dev-secret")
	demo := env("DEMO_MODE", "true") == "true"
	if !demo && (token == "dev-token" || secret == "dev-secret" || len(token) < 24 || len(secret) < 24) {
		log.Error("non-demo mode requires API_TOKEN and WEBHOOK_SECRET of at least 24 characters")
		os.Exit(1)
	}
	target := env("TARGET_URL", "http://127.0.0.1:8080/demo/receiver")
	u, e := url.Parse(target)
	if e != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") || (!demo && u.Scheme != "https") {
		log.Error("invalid target URL; non-demo mode requires HTTPS")
		os.Exit(1)
	}
	targets := map[string]string{"receiver": target}
	s, e := queue.Open(env("QUEUE_PATH", "data/queue.json"), number("QUEUE_CAPACITY", 2000, 1, 10000))
	if e != nil {
		log.Error("open queue", "error", e)
		os.Exit(1)
	}
	cfg := delivery.Config{Workers: number("WORKERS", 4, 1, 32), MaxAttempts: number("MAX_ATTEMPTS", 5, 1, 20), BaseDelay: 2 * time.Second, MaxDelay: 60 * time.Second, Poll: 250 * time.Millisecond, Timeout: 5 * time.Second, Secret: secret, Targets: targets}
	engine := delivery.New(s, cfg, log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() { defer close(done); engine.Run(ctx) }()
	api := httpapi.API{Store: s, Token: token, Secret: secret, Targets: targets, Demo: demo}
	server := &http.Server{Addr: addr, Handler: api.Routes(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	go func() {
		log.Info("server listening", "addr", addr, "workers", cfg.Workers, "demo", demo)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("server error", "error", err)
			stop()
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdown)
	select {
	case <-done:
	case <-shutdown.Done():
		log.Warn("shutdown timed out; interrupted jobs will recover on restart")
	}
}
