package main

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
)

type subscription struct {
	messages chan redis.XMessage
	done     chan struct{}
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
			b.broadcast(reader, message)
		})
	}

	sub := &subscription{messages: make(chan redis.XMessage), done: make(chan struct{})}
	reader.subscribers[sub] = struct{}{}
	return sub
}

func (b *Broker) unsubscribe(topic string, sub *subscription) {
	b.mu.Lock()
	defer b.mu.Unlock()

	reader := b.topics[topic]
	delete(reader.subscribers, sub)
	close(sub.done)
	if len(reader.subscribers) == 0 {
		delete(b.topics, topic)
		reader.cancel()
	}
}

func (b *Broker) broadcast(reader *topicReader, message redis.XMessage) {
	b.mu.Lock()
	subscribers := make([]*subscription, 0, len(reader.subscribers))
	for sub := range reader.subscribers {
		subscribers = append(subscribers, sub)
	}
	b.mu.Unlock()

	for _, sub := range subscribers {
		select {
		case sub.messages <- message:
		case <-sub.done:
		}
	}
}
