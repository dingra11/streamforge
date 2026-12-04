package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"sync"
	"time"
)

type Event struct {
	ID        string    `json:"id"`
	Entity    string    `json:"entity"`
	Type      string    `json:"type"`
	Timestamp time.Time `json:"timestamp"`
	Value     float64   `json:"value"`
}
type Window struct {
	Start time.Time `json:"start"`
	Type  string    `json:"type"`
	Count int       `json:"count"`
	Sum   float64   `json:"sum"`
}
type Record struct {
	Kind  string `json:"kind"`
	Event Event  `json:"event"`
}
type Store struct {
	mu        sync.Mutex
	file      *os.File
	accepted  map[string]Event
	pending   []Event
	processed map[string]bool
	windows   map[string]Window
	duplicate int
	fatal     error
	wake      chan struct{}
}

func validate(e *Event) error {
	if e.ID == "" {
		b := make([]byte, 16)
		if _, err := rand.Read(b); err != nil {
			return err
		}
		e.ID = hex.EncodeToString(b)
	}
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now().UTC()
	}
	if len(e.ID) > 128 || e.Entity == "" || len(e.Entity) > 128 || e.Type == "" || len(e.Type) > 64 || math.IsNaN(e.Value) || math.IsInf(e.Value, 0) || math.Abs(e.Value) > 1e12 || e.Timestamp.After(time.Now().Add(5*time.Minute)) {
		return errors.New("invalid event fields or future timestamp")
	}
	e.Timestamp = e.Timestamp.UTC()
	return nil
}
