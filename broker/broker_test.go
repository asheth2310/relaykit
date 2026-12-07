package broker

import (
	"sync"
	"testing"

	"github.com/asheth2310/relaykit/metrics"
)

func TestFanOut(t *testing.T) {
	b := New(&metrics.Registry{})
	subs := make([]*Subscriber, 5)
	for i := range subs {
		subs[i] = NewSubscriber(uint64(i), 4)
		b.Subscribe("news", subs[i])
	}
	other := NewSubscriber(99, 4)
	b.Subscribe("sports", other)

	if n := b.Publish("news", []byte("hello")); n != 5 {
		t.Fatalf("delivered to %d, want 5", n)
	}
	for _, s := range subs {
		if got := string(<-s.Out); got != "hello" {
			t.Fatalf("got %q", got)
		}
	}
	if len(other.Out) != 0 {
		t.Fatal("message leaked to another topic")
	}
}

func TestUnsubscribeAndTopicGauge(t *testing.T) {
	m := &metrics.Registry{}
	b := New(m)
	s := NewSubscriber(1, 1)
	b.Subscribe("a", s)
	b.Subscribe("a", s) // idempotent
	b.Subscribe("b", s)
	if m.Topics.Load() != 2 {
		t.Fatalf("topics=%d want 2", m.Topics.Load())
	}
	b.Unsubscribe("a", s)
	if b.Subscribers("a") != 0 || m.Topics.Load() != 1 {
		t.Fatalf("unsubscribe failed: subs=%d topics=%d", b.Subscribers("a"), m.Topics.Load())
	}
	b.RemoveAll(s)
	if m.Topics.Load() != 0 {
		t.Fatalf("topics=%d want 0", m.Topics.Load())
	}
}

func TestSlowConsumerEvictedWithoutBlocking(t *testing.T) {
	m := &metrics.Registry{}
	b := New(m)
	slow := NewSubscriber(1, 1)
	fast := NewSubscriber(2, 100)
	b.Subscribe("t", slow)
	b.Subscribe("t", fast)

	for i := 0; i < 10; i++ { // slow never drains
		b.Publish("t", []byte{byte(i)})
	}
	select {
	case <-slow.Gone():
	default:
		t.Fatal("slow consumer was not evicted")
	}
	if b.Subscribers("t") != 1 {
		t.Fatalf("subscribers=%d want 1", b.Subscribers("t"))
	}
	if len(fast.Out) != 10 {
		t.Fatalf("fast consumer got %d messages, want 10", len(fast.Out))
	}
	if m.SlowConsumers.Load() != 1 {
		t.Fatalf("slow consumers metric=%d", m.SlowConsumers.Load())
	}
}

func TestConcurrentPublishSubscribe(t *testing.T) {
	b := New(&metrics.Registry{})
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		s := NewSubscriber(uint64(i), 1024)
		go func() { defer wg.Done(); b.Subscribe("c", s); b.Unsubscribe("c", s) }()
		go func() { defer wg.Done(); b.Publish("c", []byte("x")) }()
	}
	wg.Wait()
}
