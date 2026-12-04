package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReplay(t *testing.T) {
	p := filepath.Join(t.TempDir(), "events")
	s, err := openStore(p)
	if err != nil {
		t.Fatal(err)
	}
	e := Event{ID: "one", Entity: "a", Type: "click", Timestamp: time.Now().Add(-time.Hour), Value: 3}
	if ok, err := s.accept(e); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, _ := s.accept(e); ok {
		t.Fatal("duplicate accepted")
	}
	s.file.Close()
	s, err = openStore(p)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := s.process(); !ok || err != nil {
		t.Fatal(ok, err)
	}
	s.file.Close()
	s, err = openStore(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s.file.Close()
	if ok, _ := s.process(); ok {
		t.Fatal("reprocessed")
	}
	w := s.snapshot(time.Time{}, time.Time{})
	if len(w) != 1 || w[0].Count != 1 || w[0].Sum != 3 {
		t.Fatal(w)
	}
}
func TestAPI(t *testing.T) {
	s, _ := openStore(filepath.Join(t.TempDir(), "events"))
	defer s.file.Close()
	m := handlers(s)
	r := httptest.NewRecorder()
	m.ServeHTTP(r, httptest.NewRequest("POST", "/events", strings.NewReader(`{"id":"a","entity":"d","type":"view","value":2}`)))
	if r.Code != 202 {
		t.Fatal(r.Code, r.Body)
	}
	s.process()
	r = httptest.NewRecorder()
	m.ServeHTTP(r, httptest.NewRequest("GET", "/analytics", nil))
	var w []Window
	json.Unmarshal(r.Body.Bytes(), &w)
	if len(w) != 1 || w[0].Count != 1 {
		t.Fatal(r.Body)
	}
	r = httptest.NewRecorder()
	m.ServeHTTP(r, httptest.NewRequest("POST", "/events", strings.NewReader(`{"entity":""}`)))
	if r.Code != 400 {
		t.Fatal(r.Code)
	}
}
func TestWebSocket(t *testing.T) {
	s, _ := openStore(filepath.Join(t.TempDir(), "events"))
	defer s.file.Close()
	srv := httptest.NewServer(handlers(s))
	defer srv.Close()
	c, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(3 * time.Second))
	fmt.Fprint(c, "GET /live HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
	r := bufio.NewReader(c)
	line, _ := r.ReadString('\n')
	if !strings.Contains(line, "101") {
		t.Fatal(line)
	}
	for {
		line, err = r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	var h [2]byte
	if _, err = io.ReadFull(r, h[:]); err != nil {
		t.Fatal(err)
	}
	if h[0] != 0x81 {
		t.Fatal(h)
	}
	n := int(h[1])
	if n == 126 {
		var b [2]byte
		io.ReadFull(r, b[:])
		n = int(b[0])*256 + int(b[1])
	}
	b := make([]byte, n)
	io.ReadFull(r, b)
	if !strings.Contains(string(b), "metrics") {
		t.Fatal(string(b))
	}
}
