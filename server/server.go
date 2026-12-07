// Package server runs the relaykit TCP listener: one reader and one writer
// goroutine per connection, with batched, flushed writes.
package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asheth2310/relaykit/broker"
	"github.com/asheth2310/relaykit/metrics"
	"github.com/asheth2310/relaykit/protocol"
)

// Config tunes the server.
type Config struct {
	Addr        string        // TCP listen address, e.g. ":7400"
	QueueDepth  int           // per-client outbound queue (frames)
	IdleTimeout time.Duration // close connections silent for this long
}

// Server is a relaykit TCP broker server.
type Server struct {
	cfg    Config
	b      *broker.Broker
	m      *metrics.Registry
	log    *slog.Logger
	ln     net.Listener
	nextID atomic.Uint64

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
}

// New builds a server around an existing broker and metrics registry.
func New(cfg Config, b *broker.Broker, m *metrics.Registry, log *slog.Logger) *Server {
	if cfg.QueueDepth <= 0 {
		cfg.QueueDepth = 1024
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 90 * time.Second
	}
	return &Server{cfg: cfg, b: b, m: m, log: log, conns: make(map[net.Conn]struct{})}
}

// Listen binds the TCP socket. Call Serve afterwards.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

// Addr returns the bound address (useful when listening on ":0").
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// Serve accepts connections until ctx is cancelled, then drains.
func (s *Server) Serve(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		s.ln.Close()
		s.mu.Lock()
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
	}()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				s.wg.Wait()
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return err
		}
		if tc, ok := c.(*net.TCPConn); ok {
			tc.SetNoDelay(true)
			tc.SetKeepAlive(true)
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.m.ConnsOpen.Add(1)
		s.m.ConnsTotal.Add(1)
		s.wg.Add(1)
		go s.handle(c)
	}
}

func (s *Server) handle(c net.Conn) {
	defer s.wg.Done()
	sub := broker.NewSubscriber(s.nextID.Add(1), s.cfg.QueueDepth)
	done := make(chan struct{})
	var once sync.Once
	closeConn := func() {
		once.Do(func() {
			close(done)
			c.Close()
			s.b.RemoveAll(sub)
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
			s.m.ConnsOpen.Add(-1)
		})
	}
	readerDone := make(chan struct{})
	writerDone := make(chan struct{})
	defer func() {
		// Let the writer flush anything already queued (e.g. an ERR frame)
		// before the socket is closed.
		close(readerDone)
		select {
		case <-writerDone:
		case <-time.After(time.Second):
		}
		closeConn()
	}()

	// Writer: drain the queue, flushing only when it is momentarily empty
	// so bursts are coalesced into fewer syscalls.
	go func() {
		defer close(writerDone)
		defer closeConn()
		w := bufio.NewWriterSize(c, 64<<10)
		for {
			select {
			case f := <-sub.Out:
				if _, err := w.Write(f); err != nil {
					return
				}
				if len(sub.Out) == 0 {
					if err := w.Flush(); err != nil {
						return
					}
				}
			case <-sub.Gone():
				if b, err := protocol.Encode(protocol.Frame{Type: protocol.TypeErr, Data: []byte("slow consumer")}); err == nil {
					c.SetWriteDeadline(time.Now().Add(time.Second))
					w.Write(b)
					w.Flush()
				}
				return
			case <-readerDone:
				c.SetWriteDeadline(time.Now().Add(time.Second))
				for {
					select {
					case f := <-sub.Out:
						if _, err := w.Write(f); err != nil {
							return
						}
					default:
						w.Flush()
						return
					}
				}
			case <-done:
				return
			}
		}
	}()

	r := bufio.NewReaderSize(c, 64<<10)
	for {
		c.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout))
		f, err := protocol.Read(r)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				var ne net.Error
				if !(errors.As(err, &ne) && ne.Timeout()) {
					s.m.ProtocolErrors.Add(1)
					s.sendErr(sub, err.Error())
				}
			}
			return
		}
		switch f.Type {
		case protocol.TypeSub:
			s.b.Subscribe(f.Topic, sub)
		case protocol.TypeUnsub:
			s.b.Unsubscribe(f.Topic, sub)
		case protocol.TypePub:
			out, err := protocol.Encode(protocol.Frame{Type: protocol.TypeMsg, Topic: f.Topic, Data: f.Data})
			if err != nil {
				s.m.ProtocolErrors.Add(1)
				s.sendErr(sub, err.Error())
				continue
			}
			s.b.Publish(f.Topic, out)
		case protocol.TypePing:
			if b, err := protocol.Encode(protocol.Frame{Type: protocol.TypePong}); err == nil {
				select {
				case sub.Out <- b:
				default:
				}
			}
		case protocol.TypePong:
		default:
			s.m.ProtocolErrors.Add(1)
			s.sendErr(sub, "unexpected frame type")
		}
	}
}

func (s *Server) sendErr(sub *broker.Subscriber, msg string) {
	b, err := protocol.Encode(protocol.Frame{Type: protocol.TypeErr, Data: []byte(msg)})
	if err != nil {
		return
	}
	select {
	case sub.Out <- b:
	default:
	}
}
