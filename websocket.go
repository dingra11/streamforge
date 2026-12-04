package main

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

func frame(conn net.Conn, opcode byte, p []byte) error {
	header := []byte{0x80 | opcode}
	n := len(p)
	if n < 126 {
		header = append(header, byte(n))
	} else if n <= 65535 {
		header = append(header, 126, byte(n>>8), byte(n))
	} else {
		header = append(header, 127)
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(n))
		header = append(header, b...)
	}
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := conn.Write(append(header, p...))
	return err
}
func live(s Backend, w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Sec-WebSocket-Key")
	raw, err := base64.StdEncoding.DecodeString(key)
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || len(raw) != 16 || err != nil || r.Header.Get("Sec-WebSocket-Version") != "13" {
		fail(w, 400, "WebSocket upgrade required")
		return
	}
	h, ok := w.(http.Hijacker)
	if !ok {
		fail(w, 500, "upgrade unsupported")
		return
	}
	conn, rw, err := h.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	hash := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(hash[:]))
	if rw.Flush() != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			var hdr [2]byte
			if _, err := io.ReadFull(rw, hdr[:]); err != nil {
				return
			}
			if hdr[0]&15 == 8 {
				return
			}
			n := int(hdr[1] & 127)
			if n >= 126 || hdr[1]&128 == 0 {
				return
			}
			b := make([]byte, n+4)
			if _, err := io.ReadFull(rw, b); err != nil {
				return
			}
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		b, _ := json.Marshal(map[string]any{"metrics": s.metrics(), "windows": s.snapshot(time.Now().Add(-time.Hour), time.Time{})})
		if frame(conn, 1, b) != nil {
			return
		}
		select {
		case <-done:
			return
		case <-ticker.C:
		}
	}
}
