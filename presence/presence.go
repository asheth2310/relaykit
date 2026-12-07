// Package presence tracks client liveness with UDP heartbeats.
//
// Clients send a datagram "HB <client-id>" every few seconds; the server
// replies "ACK <alive-count>". A client is considered alive while its last
// heartbeat is younger than the TTL. UDP is used deliberately: a lost
// heartbeat is harmless, and it keeps liveness traffic off the TCP stream.
package presence

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/asheth2310/relaykit/metrics"
)

const maxIDLen = 64

// Tracker records the last heartbeat time of each client id.
type Tracker struct {
	ttl  time.Duration
	m    *metrics.Registry
	mu   sync.Mutex
	seen map[string]time.Time
	now  func() time.Time
}

// NewTracker returns a tracker that expires clients after ttl.
func NewTracker(ttl time.Duration, m *metrics.Registry) *Tracker {
	return &Tracker{ttl: ttl, m: m, seen: make(map[string]time.Time), now: time.Now}
}

// Beat records a heartbeat for id.
func (t *Tracker) Beat(id string) {
	t.mu.Lock()
	t.seen[id] = t.now()
	t.mu.Unlock()
	t.m.HeartbeatsRecv.Add(1)
}

// Sweep drops expired ids and returns the number still alive.
func (t *Tracker) Sweep() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	cutoff := t.now().Add(-t.ttl)
	for id, ts := range t.seen {
		if ts.Before(cutoff) {
			delete(t.seen, id)
		}
	}
	n := len(t.seen)
	t.m.PresenceAlive.Store(int64(n))
	return n
}

// Alive reports whether id has a heartbeat within the TTL.
func (t *Tracker) Alive(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	ts, ok := t.seen[id]
	return ok && !ts.Before(t.now().Add(-t.ttl))
}

// ParseHeartbeat validates a datagram and returns the client id.
func ParseHeartbeat(p []byte) (string, error) {
	p = bytes.TrimSpace(p)
	if !bytes.HasPrefix(p, []byte("HB ")) {
		return "", errors.New("presence: not a heartbeat")
	}
	id := string(bytes.TrimSpace(p[3:]))
	if id == "" || len(id) > maxIDLen {
		return "", errors.New("presence: bad client id")
	}
	return id, nil
}

// Serve listens on a UDP socket until ctx is done.
func (t *Tracker) Serve(ctx context.Context, pc net.PacketConn) error {
	go func() { <-ctx.Done(); pc.Close() }()
	go func() {
		tick := time.NewTicker(t.ttl / 2)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				t.Sweep()
			}
		}
	}()
	buf := make([]byte, 512)
	for {
		n, addr, err := pc.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		id, err := ParseHeartbeat(buf[:n])
		if err != nil {
			continue
		}
		t.Beat(id)
		alive := t.Sweep()
		pc.WriteTo([]byte("ACK "+strconv.Itoa(alive)), addr)
	}
}
