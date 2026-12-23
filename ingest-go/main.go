// Command ingest replays a JSONL feed into Kafka at a configurable rate,
// simulating a live social/news/sensor firehose. Messages are keyed by city so
// events from the same location land on the same partition (ordered per city).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
)

var (
	published = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ingest_events_published_total", Help: "Events published to Kafka",
	}, []string{"source"})
	publishErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "ingest_publish_errors_total", Help: "Failed Kafka writes",
	})
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func loadEvents(path string) ([]map[string]interface{}, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var events []map[string]interface{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e map[string]interface{}
		if err := json.Unmarshal(sc.Bytes(), &e); err == nil {
			events = append(events, e)
		}
	}
	return events, sc.Err()
}

func main() {
	brokers := env("KAFKA_BROKERS", "localhost:9092")
	topic := env("TOPIC", "raw-events")
	rate, _ := strconv.Atoi(env("RATE_PER_SEC", "25"))
	events, err := loadEvents(env("FEED_FILE", "/data/stream.jsonl"))
	if err != nil || len(events) == 0 {
		log.Fatalf("cannot load feed: %v", err)
	}

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		BatchTimeout:           20 * time.Millisecond,
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
	}
	defer writer.Close()

	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println(http.ListenAndServe(":2112", nil))
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ticker := time.NewTicker(time.Second / time.Duration(rate))
	defer ticker.Stop()
	log.Printf("ingest: %d events -> %s/%s at %d msg/s (looping)", len(events), brokers, topic, rate)

	for i := 0; ; i++ {
		select {
		case <-ctx.Done():
			log.Println("shutting down")
			return
		case <-ticker.C:
		}
		e := make(map[string]interface{}, 8)
		for k, v := range events[i%len(events)] {
			e[k] = v
		}
		e["id"] = fmt.Sprintf("%v-%d", e["id"], i/len(events))
		e["ingested_at"] = time.Now().UnixMilli()
		payload, _ := json.Marshal(e)
		city, _ := e["city"].(string)
		if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(city), Value: payload}); err != nil {
			publishErrors.Inc()
			log.Printf("write failed: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}
		src, _ := e["source"].(string)
		published.WithLabelValues(src).Inc()
	}
}
