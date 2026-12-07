// Package client is a minimal Go client for relaykit.
package client

import (
	"bufio"
	"net"
	"sync"
	"time"

	"github.com/asheth2310/relaykit/protocol"
)

// Client is a connection to a relaykit server. Publish/Subscribe are safe
// for concurrent use; Next must be called from a single goroutine.
type Client struct {
	conn net.Conn
	r    *bufio.Reader
	wmu  sync.Mutex
	w    *bufio.Writer
}

// Dial connects to addr.
func Dial(addr string) (*Client, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	return &Client{conn: c, r: bufio.NewReaderSize(c, 64<<10), w: bufio.NewWriterSize(c, 64<<10)}, nil
}

func (c *Client) send(f protocol.Frame, flush bool) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := protocol.Write(c.w, f); err != nil {
		return err
	}
	if flush {
		return c.w.Flush()
	}
	return nil
}

// Subscribe registers interest in topic.
func (c *Client) Subscribe(topic string) error {
	return c.send(protocol.Frame{Type: protocol.TypeSub, Topic: topic}, true)
}

// Unsubscribe removes interest in topic.
func (c *Client) Unsubscribe(topic string) error {
	return c.send(protocol.Frame{Type: protocol.TypeUnsub, Topic: topic}, true)
}

// Publish sends data to topic and flushes immediately.
func (c *Client) Publish(topic string, data []byte) error {
	return c.send(protocol.Frame{Type: protocol.TypePub, Topic: topic, Data: data}, true)
}

// PublishBuffered queues a publish without flushing; call Flush later.
func (c *Client) PublishBuffered(topic string, data []byte) error {
	return c.send(protocol.Frame{Type: protocol.TypePub, Topic: topic, Data: data}, false)
}

// Flush writes any buffered frames.
func (c *Client) Flush() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.w.Flush()
}

// Ping sends a PING frame.
func (c *Client) Ping() error { return c.send(protocol.Frame{Type: protocol.TypePing}, true) }

// Next blocks for the next frame from the server.
func (c *Client) Next() (protocol.Frame, error) { return protocol.Read(c.r) }

// SetReadDeadline bounds the next Next call.
func (c *Client) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }
