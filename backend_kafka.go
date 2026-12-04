//go:build kafka

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/segmentio/kafka-go"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

type KafkaBackend struct {
	db         *sql.DB
	writer     *kafka.Writer
	reader     *kafka.Reader
	dlq        *kafka.Writer
	brokers    []string
	received   atomic.Int64
	failed     atomic.Int64
	duplicates atomic.Int64
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func chooseBackend() (Backend, error) {
	if os.Getenv("BACKEND") != "kafka" {
		return localBackend(), nil
	}
	brokers := strings.Split(env("KAFKA_BROKERS", "kafka:9092"), ",")
	db, err := sql.Open("pgx", env("DATABASE_URL", "postgres://stream:stream@postgres:5432/stream?sslmode=disable"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(12)
	var last error
	for i := 0; i < 45; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, last = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS event_ids(id text PRIMARY KEY); CREATE TABLE IF NOT EXISTS windows(start_at timestamptz NOT NULL, event_type text NOT NULL, n bigint NOT NULL, total double precision NOT NULL, PRIMARY KEY(start_at,event_type));`)
		cancel()
		if last == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if last != nil {
		return nil, last
	}
	w := func(topic string) *kafka.Writer {
		return &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, AllowAutoTopicCreation: true, WriteTimeout: 5 * time.Second}
	}
	b := &KafkaBackend{db: db, writer: w("events"), dlq: w("events-dlq"), reader: kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: "events", GroupID: "streamforge-v1", MinBytes: 1, MaxBytes: 1 << 20, CommitInterval: 0}), brokers: brokers}
	go b.consume()
	return b, nil
}
func (b *KafkaBackend) accept(e Event) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	v, err := json.Marshal(e)
	if err == nil {
		err = b.writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.Entity), Value: v, Time: time.Now()})
	}
	if err != nil {
		b.failed.Add(1)
		return false, err
	}
	b.received.Add(1)
	return true, nil
}
func (b *KafkaBackend) persist(e Event) error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "INSERT INTO event_ids(id) VALUES($1) ON CONFLICT DO NOTHING", e.ID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if err = tx.Commit(); err == nil {
			b.duplicates.Add(1)
		}
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO windows(start_at,event_type,n,total) VALUES($1,$2,1,$3) ON CONFLICT(start_at,event_type) DO UPDATE SET n=windows.n+1,total=windows.total+EXCLUDED.total`, e.Timestamp.UTC().Truncate(time.Minute), e.Type, e.Value)
	if err != nil {
		return err
	}
	return tx.Commit()
}
func (b *KafkaBackend) consume() {
	for {
		m, err := b.reader.FetchMessage(context.Background())
		if err != nil {
			log.Print(err)
			time.Sleep(time.Second)
			continue
		}
		var e Event
		invalid := json.Unmarshal(m.Value, &e) != nil || e.ID == "" || validate(&e) != nil
		for {
			if invalid {
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				err = b.dlq.WriteMessages(ctx, kafka.Message{Key: m.Key, Value: m.Value})
				cancel()
			} else {
				err = b.persist(e)
			}
			if err == nil {
				break
			}
			log.Print(err)
			b.failed.Add(1)
			time.Sleep(time.Second)
		}
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			err = b.reader.CommitMessages(ctx, m)
			cancel()
			if err == nil {
				break
			}
			log.Print(err)
			time.Sleep(time.Second)
		}
	}
}
func (b *KafkaBackend) snapshot(from, to time.Time) []Window {
	out := []Window{}
	var f, t any
	if !from.IsZero() {
		f = from
	}
	if !to.IsZero() {
		t = to
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rows, err := b.db.QueryContext(ctx, `SELECT start_at,event_type,n,total FROM windows WHERE ($1::timestamptz IS NULL OR start_at >= $1) AND ($2::timestamptz IS NULL OR start_at < $2) ORDER BY start_at,event_type`, f, t)
	if err != nil {
		log.Print(err)
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var w Window
		if err = rows.Scan(&w.Start, &w.Type, &w.Count, &w.Sum); err == nil {
			out = append(out, w)
		}
	}
	return out
}
func (b *KafkaBackend) metrics() map[string]int {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var n int
	_ = b.db.QueryRowContext(ctx, "SELECT count(*) FROM event_ids").Scan(&n)
	return map[string]int{"published_this_process": int(b.received.Load()), "processed": n, "duplicates_this_process": int(b.duplicates.Load()), "errors_this_process": int(b.failed.Load())}
}
func (b *KafkaBackend) health() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := b.db.PingContext(ctx); err != nil {
		return "Kafka/PostgreSQL", err
	}
	c, err := kafka.DialContext(ctx, "tcp", b.brokers[0])
	if err != nil {
		return "Kafka/PostgreSQL", fmt.Errorf("broker: %w", err)
	}
	c.Close()
	return "Kafka/PostgreSQL", nil
}
