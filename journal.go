package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"
)

func openStore(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	s := &Store{file: f, accepted: map[string]Event{}, processed: map[string]bool{}, windows: map[string]Window{}, wake: make(chan struct{}, 1)}
	r := bufio.NewReader(f)
	var offset int64
	for {
		line, e := r.ReadBytes('\n')
		if e == io.EOF {
			if len(line) > 0 {
				if err = f.Truncate(offset); err != nil {
					f.Close()
					return nil, err
				}
			}
			break
		}
		if e != nil {
			f.Close()
			return nil, e
		}
		var rec Record
		if json.Unmarshal(line, &rec) != nil {
			f.Close()
			return nil, fmt.Errorf("corrupt journal at %d", offset)
		}
		switch rec.Kind {
		case "accept":
			if _, ok := s.accepted[rec.Event.ID]; !ok {
				s.accepted[rec.Event.ID] = rec.Event
				s.pending = append(s.pending, rec.Event)
			}
		case "process":
			s.apply(rec.Event)
		default:
			f.Close()
			return nil, errors.New("invalid journal record")
		}
		offset += int64(len(line))
	}
	if _, err = f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	remaining := s.pending[:0]
	for _, e := range s.pending {
		if !s.processed[e.ID] {
			remaining = append(remaining, e)
		}
	}
	s.pending = remaining
	return s, nil
}
func (s *Store) append(rec Record) error {
	if s.fatal != nil {
		return s.fatal
	}
	b, err := json.Marshal(rec)
	if err == nil {
		_, err = s.file.Write(append(b, '\n'))
	}
	if err == nil {
		err = s.file.Sync()
	}
	if err != nil {
		s.fatal = err
	}
	return err
}
func (s *Store) accept(e Event) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.accepted[e.ID]; ok {
		s.duplicate++
		return false, nil
	}
	if os.Getenv("RENDER_DEMO") == "1" && len(s.accepted) >= 5000 {
		return false, errors.New("demo event quota reached; try after the service resets")
	}
	if len(s.pending) >= 10000 {
		return false, errors.New("queue full")
	}
	if err := s.append(Record{"accept", e}); err != nil {
		return false, err
	}
	s.accepted[e.ID] = e
	s.pending = append(s.pending, e)
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return true, nil
}
func (s *Store) apply(e Event) {
	if s.processed[e.ID] {
		return
	}
	s.processed[e.ID] = true
	start := e.Timestamp.UTC().Truncate(time.Minute)
	key := start.Format(time.RFC3339) + "\x00" + e.Type
	w := s.windows[key]
	w.Start = start
	w.Type = e.Type
	w.Count++
	w.Sum += e.Value
	s.windows[key] = w
}
func (s *Store) process() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return false, nil
	}
	e := s.pending[0]
	if err := s.append(Record{"process", e}); err != nil {
		return false, err
	}
	s.apply(e)
	s.pending[0] = Event{}
	s.pending = s.pending[1:]
	return true, nil
}
func (s *Store) run() {
	for {
		ok, err := s.process()
		if err != nil {
			log.Print(err)
			time.Sleep(time.Second)
		} else if !ok {
			select {
			case <-s.wake:
			case <-time.After(time.Second):
			}
		}
	}
}
func (s *Store) snapshot(from, to time.Time) []Window {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []Window{}
	for _, w := range s.windows {
		if (from.IsZero() || !w.Start.Before(from)) && (to.IsZero() || w.Start.Before(to)) {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Start.Equal(out[j].Start) {
			return out[i].Type < out[j].Type
		}
		return out[i].Start.Before(out[j].Start)
	})
	return out
}
func (s *Store) metrics() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return map[string]int{"accepted": len(s.accepted), "processed": len(s.processed), "pending": len(s.pending), "duplicates": s.duplicate}
}
