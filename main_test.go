package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestStreamlineRedisFlow(t *testing.T) {
	redisClient := NewRedisClient()
	defer redisClient.Close()

	// Ping Redis to make sure it's up
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := redisClient.Ping(ctx).Err(); err != nil {
		t.Fatalf("Redis is not available: %v", err)
	}

	server := httptest.NewServer(newHandler(&Broker{}, redisClient, heartbeatInterval))
	defer server.Close()

	// 1. Subscribe to SSE endpoint
	req, err := http.NewRequest("GET", server.URL+"/stream?topic=deployments", nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("failed to connect to SSE stream: %v", err)
	}
	defer resp.Body.Close()

	if resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("expected text/event-stream, got %s", resp.Header.Get("Content-Type"))
	}

	// Read SSE messages in background channel
	eventName := make(chan string, 1)
	msgChan := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if name, ok := strings.CutPrefix(line, "event: "); ok {
				eventName <- name
			}
			if strings.HasPrefix(line, "data: ") {
				msgChan <- strings.TrimPrefix(line, "data: ")
				return
			}
		}
	}()

	// 2. POST an event to /events
	eventData := Event{
		Topic:   "deployments",
		Type:    "DEPLOY_SUCCESS",
		Payload: json.RawMessage(`{"version":"v1.2.3","status":"deployed"}`),
	}
	body, _ := json.Marshal(eventData)

	postResp, err := http.Post(server.URL+"/events", "application/json", bytes.NewBuffer(body))
	if err != nil {
		t.Fatalf("failed to post event: %v", err)
	}
	defer postResp.Body.Close()

	if postResp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", postResp.StatusCode)
	}

	// 3. Wait for event to arrive over SSE stream
	select {
	case msg := <-msgChan:
		select {
		case name := <-eventName:
			if name != eventData.Type {
				t.Errorf("got event name %q, want %q", name, eventData.Type)
			}
		default:
			t.Error("missing SSE event name")
		}
		expected := string(eventData.Payload)
		if msg != expected {
			t.Errorf("expected msg %q, got %q", expected, msg)
		} else {
			t.Logf("Success! Received event over SSE: %s", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for event on SSE stream")
	}
}

func TestStreamlineEventReplay(t *testing.T) {
	redisClient := NewRedisClient()
	defer redisClient.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := redisClient.Ping(ctx).Err(); err != nil {
		t.Fatalf("Redis is not available: %v", err)
	}

	server := httptest.NewServer(newHandler(&Broker{}, redisClient, heartbeatInterval))
	defer server.Close()

	topic := fmt.Sprintf("legacy-replay-%d", time.Now().UnixNano())
	defer redisClient.Del(ctx, "events:"+topic)
	if err := redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: "events:" + topic,
		Values: map[string]any{"type": "REPLAY_EVENT", "payload": "replayed payload"},
	}).Err(); err != nil {
		t.Fatal(err)
	}

	// 2. Connect with Last-Event-ID: 0-0 header
	req, err := http.NewRequest("GET", server.URL+"/stream?topic="+topic, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Last-Event-ID", "0-0")

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("failed to connect to SSE stream: %v", err)
	}
	defer resp.Body.Close()

	// Read replayed message
	msgChan := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data: ") {
				msgChan <- strings.TrimPrefix(line, "data: ")
				return
			}
		}
	}()

	select {
	case msg := <-msgChan:
		expected := `"replayed payload"`
		if msg != expected {
			t.Errorf("expected replayed msg %q, got %q", expected, msg)
		} else {
			t.Logf("Success! Replayed event received over SSE: %s", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for replayed event on SSE stream")
	}
}

func TestStreamlineIsolatesTopicsAcrossServers(t *testing.T) {
	redisClient := NewRedisClient()
	defer redisClient.Close()
	first := httptest.NewServer(newHandler(&Broker{}, redisClient, heartbeatInterval))
	defer first.Close()
	second := httptest.NewServer(newHandler(&Broker{}, redisClient, heartbeatInterval))
	defer second.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	topics := []string{"deployments", "alerts", "alerts"}
	servers := []*httptest.Server{first, first, second}
	readers := make([]*bufio.Scanner, len(topics))
	for i, topic := range topics {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, servers[i].URL+"/stream?topic="+topic, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := servers[i].Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("subscribe to %s: status %d", topic, resp.StatusCode)
		}
		readers[i] = bufio.NewScanner(resp.Body)
	}

	for _, topic := range []string{"alerts", "deployments"} {
		body, err := json.Marshal(Event{Topic: topic, Type: "NOTICE", Payload: json.RawMessage(strconv.Quote(topic))})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := second.Client().Post(second.URL+"/events", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("publish to %s: status %d", topic, resp.StatusCode)
		}
	}

	for i, scanner := range readers {
		for scanner.Scan() && !strings.HasPrefix(scanner.Text(), "data: ") {
		}
		want := fmt.Sprintf("data: %q", topics[i])
		if scanner.Text() != want {
			t.Errorf("subscription %d: got %q, want %q (%v)", i, scanner.Text(), want, scanner.Err())
		}
	}
}

type pausedReplayWriter struct {
	http.ResponseWriter
	resume <-chan struct{}
}

func (w *pausedReplayWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *pausedReplayWriter) Flush() {
	w.ResponseWriter.(http.Flusher).Flush()
	<-w.resume
}

func TestStreamlineReplaysIntoLiveDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	redisClient := NewRedisClient()
	defer redisClient.Close()
	topic := fmt.Sprintf("replay-handoff-%d", time.Now().UnixNano())
	defer redisClient.Del(ctx, "events:"+topic)

	publish := func(payload string) string {
		t.Helper()
		id, err := redisClient.XAdd(ctx, &redis.XAddArgs{
			Stream: "events:" + topic,
			Values: map[string]any{"type": "NOTICE", "payload": payload},
		}).Result()
		if err != nil {
			t.Fatal(err)
		}
		return id
	}

	lastID := publish("already seen")
	want := make([]string, 0, 132)
	for i := range 130 {
		want = append(want, publish(fmt.Sprintf("historical %d", i)))
	}

	resume := make(chan struct{})
	var resumeOnce sync.Once
	unpause := func() { resumeOnce.Do(func() { close(resume) }) }
	handler := newHandler(&Broker{}, redisClient, heartbeatInterval)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(&pausedReplayWriter{ResponseWriter: w, resume: resume}, r)
	}))
	defer server.Close()
	defer unpause()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/stream?topic="+topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Last-Event-ID", lastID)
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("subscribe: status %d", resp.StatusCode)
	}

	want = append(want, publish("published during replay"), publish("also live"))
	unpause()

	scanner := bufio.NewScanner(resp.Body)
	for _, id := range want {
		for scanner.Scan() && !strings.HasPrefix(scanner.Text(), "id: ") {
		}
		if scanner.Text() != "id: "+id {
			t.Fatalf("got %q, want ID %s (%v)", scanner.Text(), id, scanner.Err())
		}
	}
}

func TestBrokerDisconnectsSlowSubscriber(t *testing.T) {
	slow := &subscription{messages: make(chan redis.XMessage, subscriberBuffer), done: make(chan struct{})}
	fast := &subscription{messages: make(chan redis.XMessage, subscriberBuffer), done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := &topicReader{
		subscribers: map[*subscription]struct{}{slow: {}, fast: {}},
		cancel:      cancel,
	}
	broker := &Broker{topics: map[string]*topicReader{"alerts": reader}}

	for i := 1; i <= subscriberBuffer+1; i++ {
		message := redis.XMessage{ID: fmt.Sprintf("1-%d", i)}
		broker.broadcast("alerts", reader, message)
		select {
		case got := <-fast.messages:
			if got.ID != message.ID {
				t.Fatalf("got %s, want %s", got.ID, message.ID)
			}
		default:
			t.Fatal("fast subscriber missed an event")
		}
	}

	select {
	case <-slow.done:
	default:
		t.Fatal("slow subscriber remains connected")
	}
	broker.unsubscribe("alerts", slow)
	broker.unsubscribe("alerts", fast)
	if ctx.Err() != context.Canceled {
		t.Fatal("reader still runs after the last subscriber left")
	}
}

func TestStreamlineHeartbeatsAndShutdown(t *testing.T) {
	redisClient := NewRedisClient()
	defer redisClient.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverCtx, stop := context.WithCancel(context.Background())
	defer stop()
	stopped := make(chan error, 1)
	go func() {
		stopped <- serve(serverCtx, listener, newHandler(&Broker{}, redisClient, 10*time.Millisecond))
	}()

	requestCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, "http://"+listener.Addr().String()+"/stream?topic=alerts", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil || line != ": heartbeat\n" {
		t.Fatalf("got %q (%v), want a heartbeat", line, err)
	}
	stop()
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatalf("stream did not close cleanly: %v", err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-requestCtx.Done():
		t.Fatal("server did not shut down")
	}
}
