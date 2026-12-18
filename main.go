package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	heartbeatInterval  = 15 * time.Second
	streamWriteTimeout = 3 * time.Second
	shutdownTimeout    = 5 * time.Second
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Println("request received at health handler")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func streamHandler(broker *Broker, redisClient *redis.Client, heartbeat time.Duration, w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic is required", http.StatusBadRequest)
		return
	}

	_, ok := w.(http.Flusher)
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

	controller := http.NewResponseController(w)
	flush := func(data string) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sub.done:
			return context.Canceled
		default:
		}
		if err := controller.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		defer controller.SetWriteDeadline(time.Time{})
		if data != "" {
			if _, err := io.WriteString(w, data); err != nil {
				return err
			}
		}
		return controller.Flush()
	}

	write := func(message redis.XMessage) error {
		eventType, ok := message.Values["type"].(string)
		if !ok {
			return nil
		}
		payload, ok := message.Values["payload_json"].(string)
		if !ok {
			legacy, ok := message.Values["payload"].(string)
			if !ok {
				return nil
			}
			encoded, err := json.Marshal(legacy)
			if err != nil {
				return err
			}
			payload = string(encoded)
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, []byte(payload)); err != nil {
			return err
		}
		if strings.ContainsAny(eventType, "\r\n") {
			return flush(fmt.Sprintf("id: %s\ndata: %s\n\n", message.ID, compact.String()))
		}
		return flush(fmt.Sprintf("id: %s\nevent: %s\ndata: %s\n\n", message.ID, eventType, compact.String()))
	}

	w.WriteHeader(http.StatusOK)
	if err := flush(""); err != nil {
		return
	}

	if lastID != "" && through.after(resume) {
		if err := replayEvents(ctx, redisClient, topic, resume, through, write); err != nil {
			return
		}
	}
	if resume.after(through) {
		through = resume
	}
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.done:
			return
		case <-ticker.C:
			if err := flush(": heartbeat\n\n"); err != nil {
				return
			}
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
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	err = publishEvent(ctx, redis, event)
	if err != nil {
		fmt.Println("failed to publish event:", err.Error())
		http.Error(w, "failed to publish event", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func newHandler(broker *Broker, redisClient *redis.Client, heartbeat time.Duration) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) { streamHandler(broker, redisClient, heartbeat, w, r) })
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) { publishEventsHandler(redisClient, w, r) })
	return mux
}

func serve(ctx context.Context, listener net.Listener, handler http.Handler) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &http.Server{
		Handler: handler,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
	stopped := make(chan error, 1)
	go func() {
		<-ctx.Done()
		deadline, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		err := server.Shutdown(deadline)
		if err != nil {
			server.Close()
		}
		stopped <- err
	}()

	err := server.Serve(listener)
	cancel()
	shutdownErr := <-stopped
	if errors.Is(err, http.ErrServerClosed) {
		return shutdownErr
	}
	return err
}

func startServer(ctx context.Context, port string) error {
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return err
	}
	redisClient := NewRedisClient()
	defer redisClient.Close()
	fmt.Printf("streamline server listening on %s\n", listener.Addr())
	return serve(ctx, listener, newHandler(&Broker{}, redisClient, heartbeatInterval))
}

func main() {
	port := flag.String("port", "8080", "port to listen on")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := startServer(ctx, *port); err != nil {
		fmt.Fprintln(os.Stderr, "server failed:", err)
		os.Exit(1)
	}
}
