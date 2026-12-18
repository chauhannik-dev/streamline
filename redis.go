package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

func NewRedisClient() *redis.Client {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	return redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
}

func publishEvent(ctx context.Context, client *redis.Client, event Event) error {
	raw := event.Payload
	if len(raw) == 0 {
		raw = json.RawMessage(`""`)
	}
	var legacy string
	if raw[0] == '"' {
		if err := json.Unmarshal(raw, &legacy); err != nil {
			return err
		}
	} else {
		legacy = string(raw)
	}

	return client.XAdd(ctx, &redis.XAddArgs{
		Stream: "events:" + event.Topic,
		Values: map[string]any{
			"type":         event.Type,
			"payload":      legacy,
			"payload_json": string(raw),
		},
	}).Err()
}

func latestEventID(ctx context.Context, client *redis.Client, topic string) (string, error) {
	messages, err := client.XRevRangeN(ctx, "events:"+topic, "+", "-", 1).Result()
	if err != nil {
		return "", err
	}
	if len(messages) == 0 {
		return "0-0", nil
	}
	return messages[0].ID, nil
}

func readTopic(ctx context.Context, client *redis.Client, stream, cursor string, deliver func(redis.XMessage)) {
	for ctx.Err() == nil {
		results, err := client.XRead(ctx, &redis.XReadArgs{
			Streams: []string{stream, cursor},
			Block:   time.Second,
			Count:   128,
		}).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}

		for _, result := range results {
			for _, message := range result.Messages {
				cursor = message.ID
				deliver(message)
			}
		}
	}
}

type streamID struct {
	millis   uint64
	sequence uint64
}

func parseStreamID(raw string) (streamID, error) {
	millis, sequence, full := strings.Cut(raw, "-")
	if !full {
		sequence = "0"
	}
	ms, err := strconv.ParseUint(millis, 10, 64)
	if err != nil {
		return streamID{}, err
	}
	seq, err := strconv.ParseUint(sequence, 10, 64)
	return streamID{millis: ms, sequence: seq}, err
}

func (id streamID) after(other streamID) bool {
	return id.millis > other.millis || (id.millis == other.millis && id.sequence > other.sequence)
}

func (id streamID) String() string {
	return fmt.Sprintf("%d-%d", id.millis, id.sequence)
}

func replayEvents(ctx context.Context, client *redis.Client, topic string, from, through streamID, deliver func(redis.XMessage) error) error {
	cursor := from.String()
	for {
		messages, err := client.XRangeN(ctx, "events:"+topic, "("+cursor, through.String(), 128).Result()
		if err != nil {
			return err
		}
		for _, message := range messages {
			if err := deliver(message); err != nil {
				return err
			}
			cursor = message.ID
		}
		if len(messages) < 128 {
			return nil
		}
	}
}
