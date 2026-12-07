// Package broker implements topic-based fan-out with per-subscriber
// bounded queues, so one slow consumer can never stall publishers or
// other subscribers.
package broker

import (
	"sync"

	"github.com/asheth2310/relaykit/metrics"
)

// Subscriber receives encoded frames on Out. The broker never blocks on a
// subscriber: if Out is full the subscriber is marked slow and dropped.
type Subscriber struct {
	ID   uint64
	Out  chan []byte
	once sync.Once
	gone chan struct{}
}

// NewSubscriber creates a subscriber with a queue of the given depth.
func NewSubscriber(id uint64, queue int) *Subscriber {
	return &Subscriber{ID: id, Out: make(chan []byte, queue), gone: make(chan struct{})}
}

// Gone is closed when the broker evicts this subscriber.
func (s *Subscriber) Gone() <-chan struct{} { return s.gone }

func (s *Subscriber) evict() { s.once.Do(func() { close(s.gone) }) }

// Broker routes published frames to topic subscribers.
type Broker struct {
	mu     sync.RWMutex
	topics map[string]map[*Subscriber]struct{}
	m      *metrics.Registry
}

// New returns an empty broker.
func New(m *metrics.Registry) *Broker {
	return &Broker{topics: make(map[string]map[*Subscriber]struct{}), m: m}
}

// Subscribe adds s to topic. Subscribing twice is a no-op.
func (b *Broker) Subscribe(topic string, s *Subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	set, ok := b.topics[topic]
	if !ok {
		set = make(map[*Subscriber]struct{})
		b.topics[topic] = set
		b.m.Topics.Add(1)
	}
	set[s] = struct{}{}
}

// Unsubscribe removes s from topic.
func (b *Broker) Unsubscribe(topic string, s *Subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.removeLocked(topic, s)
}

func (b *Broker) removeLocked(topic string, s *Subscriber) {
	set, ok := b.topics[topic]
	if !ok {
		return
	}
	delete(set, s)
	if len(set) == 0 {
		delete(b.topics, topic)
		b.m.Topics.Add(-1)
	}
}

// RemoveAll removes s from every topic (called on disconnect).
func (b *Broker) RemoveAll(s *Subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for t := range b.topics {
		b.removeLocked(t, s)
	}
}

// Publish delivers the pre-encoded frame to all subscribers of topic and
// returns how many received it. Subscribers whose queue is full are
// evicted rather than blocking the publisher.
func (b *Broker) Publish(topic string, frame []byte) int {
	b.m.MsgsPublished.Add(1)
	b.mu.RLock()
	set := b.topics[topic]
	var slow []*Subscriber
	n := 0
	for s := range set {
		select {
		case s.Out <- frame:
			n++
		default:
			slow = append(slow, s)
		}
	}
	b.mu.RUnlock()
	b.m.MsgsDelivered.Add(int64(n))
	if len(slow) > 0 {
		b.m.MsgsDropped.Add(int64(len(slow)))
		for _, s := range slow {
			b.m.SlowConsumers.Add(1)
			b.RemoveAll(s)
			s.evict()
		}
	}
	return n
}

// Subscribers returns the number of subscribers on topic.
func (b *Broker) Subscribers(topic string) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.topics[topic])
}
