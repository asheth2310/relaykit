package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/asheth2310/relaykit/broker"
	"github.com/asheth2310/relaykit/client"
	"github.com/asheth2310/relaykit/metrics"
	"github.com/asheth2310/relaykit/protocol"
)

func start(t *testing.T, queue int) (string, *metrics.Registry) {
	t.Helper()
	m := &metrics.Registry{}
	s := New(Config{Addr: "127.0.0.1:0", QueueDepth: queue, IdleTimeout: 5 * time.Second},
		broker.New(m), m, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Serve(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("server did not shut down")
		}
	})
	return s.Addr().String(), m
}

func dial(t *testing.T, addr string) *client.Client {
	t.Helper()
	c, err := client.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPubSubEndToEnd(t *testing.T) {
	addr, m := start(t, 64)
	sub1, sub2, pub := dial(t, addr), dial(t, addr), dial(t, addr)
	sub1.Subscribe("orders")
	sub2.Subscribe("orders")
	waitFor(t, func() bool { return m.Topics.Load() == 1 })
	time.Sleep(20 * time.Millisecond)

	if err := pub.Publish("orders", []byte("o-1")); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*client.Client{sub1, sub2} {
		s.SetReadDeadline(time.Now().Add(2 * time.Second))
		f, err := s.Next()
		if err != nil {
			t.Fatal(err)
		}
		if f.Type != protocol.TypeMsg || f.Topic != "orders" || string(f.Data) != "o-1" {
			t.Fatalf("unexpected frame %+v", f)
		}
	}
}

func TestPingPong(t *testing.T) {
	addr, _ := start(t, 8)
	c := dial(t, addr)
	c.Ping()
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	f, err := c.Next()
	if err != nil || f.Type != protocol.TypePong {
		t.Fatalf("got %+v %v", f, err)
	}
}

func TestMalformedFrameClosesWithError(t *testing.T) {
	addr, m := start(t, 8)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte{0, 0, 0, 1, 99}) // unknown type
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	b, _ := io.ReadAll(conn)
	if len(b) < 5 || protocol.Type(b[4]) != protocol.TypeErr {
		t.Fatalf("expected ERR frame, got %v", b)
	}
	waitFor(t, func() bool { return m.ProtocolErrors.Load() == 1 && m.ConnsOpen.Load() == 0 })
}

func TestOrderingPerPublisher(t *testing.T) {
	addr, m := start(t, 4096)
	sub, pub := dial(t, addr), dial(t, addr)
	sub.Subscribe("seq")
	waitFor(t, func() bool { return m.Topics.Load() == 1 })
	time.Sleep(20 * time.Millisecond)
	const n = 2000
	go func() {
		for i := 0; i < n; i++ {
			pub.PublishBuffered("seq", []byte(fmt.Sprint(i)))
		}
		pub.Flush()
	}()
	sub.SetReadDeadline(time.Now().Add(5 * time.Second))
	for i := 0; i < n; i++ {
		f, err := sub.Next()
		if err != nil {
			t.Fatalf("at %d: %v", i, err)
		}
		if string(f.Data) != fmt.Sprint(i) {
			t.Fatalf("out of order: got %s want %d", f.Data, i)
		}
	}
}

func TestManyClientsConcurrent(t *testing.T) {
	addr, m := start(t, 1024)
	const subs, msgs = 20, 200
	var ready, wg sync.WaitGroup
	ready.Add(subs)
	wg.Add(subs)
	for i := 0; i < subs; i++ {
		c := dial(t, addr)
		go func() {
			defer wg.Done()
			c.Subscribe("fan")
			ready.Done()
			c.SetReadDeadline(time.Now().Add(5 * time.Second))
			for j := 0; j < msgs; j++ {
				if _, err := c.Next(); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	ready.Wait()
	waitFor(t, func() bool { return m.ConnsOpen.Load() == subs })
	time.Sleep(50 * time.Millisecond)
	pub := dial(t, addr)
	for j := 0; j < msgs; j++ {
		pub.PublishBuffered("fan", []byte("x"))
	}
	pub.Flush()
	wg.Wait()
	if got := m.MsgsDelivered.Load(); got != subs*msgs {
		t.Fatalf("delivered=%d want %d", got, subs*msgs)
	}
}

func TestSlowConsumerIsDisconnected(t *testing.T) {
	addr, m := start(t, 2)
	slow, pub := dial(t, addr), dial(t, addr)
	slow.Subscribe("flood")
	waitFor(t, func() bool { return m.Topics.Load() == 1 })
	time.Sleep(20 * time.Millisecond)
	payload := make([]byte, 64<<10)
	for i := 0; i < 500; i++ { // slow never reads
		pub.PublishBuffered("flood", payload)
	}
	pub.Flush()
	waitFor(t, func() bool { return m.SlowConsumers.Load() >= 1 })
}
