package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"

	"github.com/redis/go-redis/v9"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Println("request received at health handler")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func streamHandler(broker *Broker, redisClient *redis.Client, w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic is required", http.StatusBadRequest)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	cursor, err := latestEventID(ctx, redisClient, topic)
	if err != nil {
		http.Error(w, "failed to read topic", http.StatusServiceUnavailable)
		return
	}

	lastID := r.Header.Get("Last-Event-ID")
	if lastID != "" {
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		if err := replayEvents(ctx, redisClient, w, flusher, topic, lastID); err != nil {
			return
		}
		cursor, err = latestEventID(ctx, redisClient, topic)
		if err != nil {
			return
		}
	}

	sub := broker.subscribe(redisClient, topic, cursor)
	defer broker.unsubscribe(topic, sub)

	if lastID == "" {
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-sub.messages:
			if _, err := w.Write([]byte(msg)); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func publishEventsHandler(redis *redis.Client, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var event Event
	err := json.NewDecoder(r.Body).Decode(&event)
	if err != nil {
		fmt.Print(err.Error())
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	err = event.validate()
	if err != nil {
		fmt.Print(err.Error())
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	err = publishEvent(ctx, redis, event.Topic, event)
	if err != nil {
		fmt.Println("failed to publish event:", err.Error())
		http.Error(w, "failed to publish event", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func newHandler(broker *Broker, redisClient *redis.Client) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) { streamHandler(broker, redisClient, w, r) })
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) { publishEventsHandler(redisClient, w, r) })
	return mux
}

func startServer(port string) error {
	fmt.Printf("streamline server starting on port %s...\n", port)

	broker := &Broker{}

	redisClient := NewRedisClient()
	defer redisClient.Close()

	if err := http.ListenAndServe(":"+port, newHandler(broker, redisClient)); err != nil {
		return err
	}
	return nil
}

func main() {
	port := flag.String("port", "8080", "port to listen on")
	flag.Parse()

	err := startServer(*port)
	if err != nil {
		fmt.Println("server failed to start:", err.Error())
	}
}
