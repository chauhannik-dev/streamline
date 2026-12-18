package main

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
)

const subscriberBuffer = 64

type subscription struct {
	messages chan redis.XMessage
	done     chan struct{}
	after    streamID
}

type topicReader struct {
	subscribers map[*subscription]struct{}
	cancel      context.CancelFunc
}

type Broker struct {
	mu     sync.Mutex
	topics map[string]*topicReader
}

func (b *Broker) subscribe(client *redis.Client, topic, cursor string) *subscription {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.topics == nil {
		b.topics = make(map[string]*topicReader)
	}
	reader := b.topics[topic]
	if reader == nil {
		ctx, cancel := context.WithCancel(context.Background())
		reader = &topicReader{subscribers: make(map[*subscription]struct{}), cancel: cancel}
		b.topics[topic] = reader
		go readTopic(ctx, client, "events:"+topic, cursor, func(message redis.XMessage) {
			b.broadcast(topic, reader, message)
		})
	}

	after, _ := parseStreamID(cursor)
	sub := &subscription{
		messages: make(chan redis.XMessage, subscriberBuffer),
		done:     make(chan struct{}),
		after:    after,
	}
	reader.subscribers[sub] = struct{}{}
	return sub
}

func (b *Broker) unsubscribe(topic string, sub *subscription) {
	b.mu.Lock()
	defer b.mu.Unlock()

	reader := b.topics[topic]
	if reader == nil {
		return
	}
	if _, exists := reader.subscribers[sub]; exists {
		b.remove(topic, reader, sub)
	}
}

func (b *Broker) remove(topic string, reader *topicReader, sub *subscription) {
	delete(reader.subscribers, sub)
	close(sub.done)
	if len(reader.subscribers) == 0 {
		delete(b.topics, topic)
		reader.cancel()
	}
}

func (b *Broker) broadcast(topic string, reader *topicReader, message redis.XMessage) {
	id, err := parseStreamID(message.ID)
	if err != nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	for sub := range reader.subscribers {
		if !id.after(sub.after) {
			continue
		}
		select {
		case sub.messages <- message:
		default:
			b.remove(topic, reader, sub)
		}
	}
}
