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

	var resume streamID
	lastID := r.Header.Get("Last-Event-ID")
	if lastID != "" {
		var err error
		resume, err = parseStreamID(lastID)
		if err != nil {
			http.Error(w, "invalid Last-Event-ID", http.StatusBadRequest)
			return
		}
	}

	cursor, err := latestEventID(ctx, redisClient, topic)
	if err != nil {
		http.Error(w, "failed to read topic", http.StatusServiceUnavailable)
		return
	}
	sub := broker.subscribe(redisClient, topic, cursor)
	defer broker.unsubscribe(topic, sub)

	snapshot, err := latestEventID(ctx, redisClient, topic)
	if err != nil {
		http.Error(w, "failed to read topic", http.StatusServiceUnavailable)
		return
	}
	through, err := parseStreamID(snapshot)
	if err != nil {
		http.Error(w, "invalid topic cursor", http.StatusInternalServerError)
		return
	}

	write := func(message redis.XMessage) error {
		eventType, typeOK := message.Values["type"].(string)
		payload, payloadOK := message.Values["payload"].(string)
		if !typeOK || !payloadOK {
			return nil
		}
		if _, err := fmt.Fprintf(w, "id: %s\ndata: {type: %s, payload: %s}\n\n", message.ID, eventType, payload); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	if lastID != "" && through.after(resume) {
		if err := replayEvents(ctx, redisClient, topic, resume, through, write); err != nil {
			return
		}
	}
	if resume.after(through) {
		through = resume
	}
	for {
		select {
		case <-ctx.Done():
			return
		case message := <-sub.messages:
			id, err := parseStreamID(message.ID)
			if err != nil || !id.after(through) {
				continue
			}
			if err := write(message); err != nil {
				return
			}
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
