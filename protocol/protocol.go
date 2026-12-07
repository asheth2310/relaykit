// Package protocol implements relaykit's length-prefixed binary wire format.
//
// Every frame on the wire is:
//
//	+----------------+--------+-------------------+
//	| length (4B BE) | type 1B| payload (len-1 B) |
//	+----------------+--------+-------------------+
//
// length counts the type byte plus the payload. Topic-carrying frames
// (SUB, UNSUB, PUB, MSG) encode their payload as:
//
//	+-----------------+-------------+------+
//	| topic len (2B)  | topic bytes | data |
//	+-----------------+-------------+------+
package protocol

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Type identifies the kind of frame.
type Type byte

const (
	TypeSub   Type = 1 // client -> server: subscribe to topic
	TypeUnsub Type = 2 // client -> server: unsubscribe from topic
	TypePub   Type = 3 // client -> server: publish data to topic
	TypeMsg   Type = 4 // server -> client: delivered message
	TypePing  Type = 5 // either direction
	TypePong  Type = 6 // either direction
	TypeErr   Type = 7 // server -> client: error string in Data
)

// MaxFrameSize bounds a single frame to protect the server from
// unbounded allocations driven by a malicious length prefix.
const MaxFrameSize = 1 << 20 // 1 MiB

// MaxTopicLen bounds topic names.
const MaxTopicLen = 255

var (
	ErrFrameTooLarge = errors.New("protocol: frame exceeds MaxFrameSize")
	ErrEmptyFrame    = errors.New("protocol: empty frame")
	ErrBadTopic      = errors.New("protocol: invalid topic")
	ErrShortPayload  = errors.New("protocol: payload too short")
)

// Frame is a decoded protocol frame.
type Frame struct {
	Type  Type
	Topic string // set for SUB, UNSUB, PUB, MSG
	Data  []byte // set for PUB, MSG, ERR
}

func hasTopic(t Type) bool {
	return t == TypeSub || t == TypeUnsub || t == TypePub || t == TypeMsg
}

// ValidTopic reports whether s is a legal topic name.
func ValidTopic(s string) bool {
	if len(s) == 0 || len(s) > MaxTopicLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= ' ' || c == 0x7f {
			return false
		}
	}
	return true
}

// Encode serialises f into a new byte slice ready to be written.
func Encode(f Frame) ([]byte, error) {
	body := 1
	if hasTopic(f.Type) {
		if !ValidTopic(f.Topic) {
			return nil, ErrBadTopic
		}
		body += 2 + len(f.Topic)
	}
	body += len(f.Data)
	if body > MaxFrameSize {
		return nil, ErrFrameTooLarge
	}
	buf := make([]byte, 4+body)
	binary.BigEndian.PutUint32(buf[0:4], uint32(body))
	buf[4] = byte(f.Type)
	off := 5
	if hasTopic(f.Type) {
		binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(f.Topic)))
		off += 2
		off += copy(buf[off:], f.Topic)
	}
	copy(buf[off:], f.Data)
	return buf, nil
}

// Write encodes f and writes it to w.
func Write(w io.Writer, f Frame) error {
	b, err := Encode(f)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

// Read reads and decodes exactly one frame from r.
func Read(r *bufio.Reader) (Frame, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return Frame{}, ErrEmptyFrame
	}
	if n > MaxFrameSize {
		return Frame{}, ErrFrameTooLarge
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return Frame{}, err
	}
	return decodeBody(body)
}

func decodeBody(body []byte) (Frame, error) {
	f := Frame{Type: Type(body[0])}
	p := body[1:]
	switch f.Type {
	case TypeSub, TypeUnsub, TypePub, TypeMsg:
		if len(p) < 2 {
			return Frame{}, ErrShortPayload
		}
		tl := int(binary.BigEndian.Uint16(p[:2]))
		if len(p) < 2+tl {
			return Frame{}, ErrShortPayload
		}
		f.Topic = string(p[2 : 2+tl])
		if !ValidTopic(f.Topic) {
			return Frame{}, ErrBadTopic
		}
		if rest := p[2+tl:]; len(rest) > 0 {
			f.Data = rest
		}
	case TypePing, TypePong:
	case TypeErr:
		f.Data = p
	default:
		return Frame{}, fmt.Errorf("protocol: unknown frame type %d", body[0])
	}
	return f, nil
}
