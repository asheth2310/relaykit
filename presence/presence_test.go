package presence

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/asheth2310/relaykit/metrics"
)

func TestParseHeartbeat(t *testing.T) {
	if id, err := ParseHeartbeat([]byte("HB worker-7\n")); err != nil || id != "worker-7" {
		t.Fatalf("got %q %v", id, err)
	}
	for _, bad := range []string{"", "HB", "HB ", "PING x", "HB " + strings.Repeat("a", 65)} {
		if _, err := ParseHeartbeat([]byte(bad)); err == nil {
			t.Errorf("%q should be rejected", bad)
		}
	}
}

func TestExpiry(t *testing.T) {
	now := time.Unix(1000, 0)
	tr := NewTracker(5*time.Second, &metrics.Registry{})
	tr.now = func() time.Time { return now }
	tr.Beat("a")
	tr.Beat("b")
	if tr.Sweep() != 2 {
		t.Fatal("want 2 alive")
	}
	now = now.Add(3 * time.Second)
	tr.Beat("b")
	now = now.Add(3 * time.Second) // a is 6s old, b is 3s old
	if n := tr.Sweep(); n != 1 || tr.Alive("a") || !tr.Alive("b") {
		t.Fatalf("alive=%d a=%v b=%v", n, tr.Alive("a"), tr.Alive("b"))
	}
}

func TestUDPRoundTrip(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tr := NewTracker(time.Second, &metrics.Registry{})
	go tr.Serve(ctx, pc)

	c, err := net.Dial("udp", pc.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Write([]byte("HB client-1")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, err := c.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(buf[:n]); got != "ACK 1" {
		t.Fatalf("got %q", got)
	}
	if !tr.Alive("client-1") {
		t.Fatal("client-1 should be alive")
	}
}
