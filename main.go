package main

import (
	"log"
	"net/http"
	"os"
	"strconv"
	"time"
)

func localBackend() Backend {
	path := os.Getenv("JOURNAL_PATH")
	if path == "" {
		path = "data/events.jsonl"
	}
	s, err := openStore(path)
	if err != nil {
		log.Fatal(err)
	}
	go s.run()
	return s
}
func main() {
	s, err := chooseBackend()
	if err != nil {
		log.Fatal(err)
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8300"
	}
	if _, err := strconv.Atoi(port); err != nil {
		log.Fatal(err)
	}
	host := os.Getenv("HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	log.Printf("StreamForge listening on %s:%s", host, port)
	server := &http.Server{Addr: host + ":" + port, Handler: handlers(s), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second}
	log.Fatal(server.ListenAndServe())
}
