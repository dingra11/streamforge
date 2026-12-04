package main

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"time"
)

//go:embed frontend
var frontend embed.FS
var dashboard, _ = frontend.ReadFile("frontend/index.html")

func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, msg string) {
	respond(w, status, map[string]string{"error": msg})
}
func decode(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return errors.New("trailing JSON")
	}
	return nil
}

type Backend interface {
	accept(Event) (bool, error)
	snapshot(time.Time, time.Time) []Window
	metrics() map[string]int
	health() (string, error)
}

func (s *Store) health() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return "local durable journal", s.fatal
}
func handlers(s Backend) *http.ServeMux {
	mux := http.NewServeMux()
	assets, _ := fs.Sub(frontend, "frontend/assets")
	mux.Handle("GET /assets/", http.StripPrefix("/assets/", http.FileServer(http.FS(assets))))
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(dashboard)
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		backend, err := s.health()
		if err != nil {
			fail(w, 503, "backend unavailable")
			return
		}
		respond(w, 200, map[string]string{"status": "ok", "backend": backend})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		for k, v := range s.metrics() {
			fmt.Fprintf(w, "streamforge_%s %d\n", k, v)
		}
	})
	mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		var e Event
		if decode(w, r, &e) != nil || validate(&e) != nil {
			fail(w, 400, "invalid event")
			return
		}
		added, err := s.accept(e)
		if err != nil {
			fail(w, 503, err.Error())
			return
		}
		respond(w, 202, map[string]any{"id": e.ID, "accepted": added, "duplicate": !added})
	})
	mux.HandleFunc("POST /events/batch", func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		if decode(w, r, &events) != nil || len(events) == 0 || len(events) > 500 {
			fail(w, 400, "expected 1-500 events")
			return
		}
		for i := range events {
			if validate(&events[i]) != nil {
				fail(w, 400, "invalid event in batch")
				return
			}
		}
		results := []map[string]any{}
		for _, e := range events {
			added, err := s.accept(e)
			if err != nil {
				respond(w, 503, map[string]any{"error": err.Error(), "results": results})
				return
			}
			results = append(results, map[string]any{"id": e.ID, "accepted": added, "duplicate": !added})
		}
		respond(w, 202, results)
	})
	mux.HandleFunc("GET /analytics", func(w http.ResponseWriter, r *http.Request) {
		var from, to time.Time
		var err error
		if v := r.URL.Query().Get("from"); v != "" {
			from, err = time.Parse(time.RFC3339, v)
			if err != nil {
				fail(w, 400, "invalid from")
				return
			}
		}
		if v := r.URL.Query().Get("to"); v != "" {
			to, err = time.Parse(time.RFC3339, v)
			if err != nil {
				fail(w, 400, "invalid to")
				return
			}
		}
		respond(w, 200, s.snapshot(from, to))
	})
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, r *http.Request) { live(s, w, r) })
	return mux
}
