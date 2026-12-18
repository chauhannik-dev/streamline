package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

func NewRedisClient() *redis.Client {
	return redis.NewClient(&redis.Options{Addr: "localhost:6379"})
}

func publishEvent(ctx context.Context, client *redis.Client, topic string, event Event) error {
	_, err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: "events:" + topic,
		Values: map[string]interface{}{
			"type":    event.Type,
			"payload": event.Payload,
		},
	}).Result()

	return err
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

func readTopic(ctx context.Context, client *redis.Client, stream, cursor string, deliver func(string)) {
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
				eventType, typeOK := message.Values["type"].(string)
				payload, payloadOK := message.Values["payload"].(string)
				if typeOK && payloadOK {
					deliver(fmt.Sprintf("id: %s\ndata: {type: %s, payload: %s}\n\n", message.ID, eventType, payload))
				}
			}
		}
	}
}

func replayEvents(ctx context.Context, client *redis.Client, w http.ResponseWriter, flusher http.Flusher, topic, lastID string) error {
	results, err := client.XRange(ctx, "events:"+topic, lastID, "+").Result()
	if err != nil {
		return err
	}

	for _, message := range results {
		if message.ID == lastID {
			continue
		}

		eventType := message.Values["type"].(string)
		payload := message.Values["payload"].(string)
		msg := fmt.Sprintf("id: %s\ndata: {type: %s, payload: %s}\n\n", message.ID, eventType, payload)

		w.Write([]byte(msg))
		flusher.Flush()
	}

	return nil
}
