package protocol

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	cases := []Frame{
		{Type: TypeSub, Topic: "orders"},
		{Type: TypeUnsub, Topic: "orders"},
		{Type: TypePub, Topic: "orders.created", Data: []byte(`{"id":42}`)},
		{Type: TypeMsg, Topic: "t", Data: []byte{0, 1, 2, 255}},
		{Type: TypePing},
		{Type: TypePong},
		{Type: TypeErr, Data: []byte("bad topic")},
	}
	var buf bytes.Buffer
	for _, f := range cases {
		if err := Write(&buf, f); err != nil {
			t.Fatalf("write %v: %v", f.Type, err)
		}
	}
	r := bufio.NewReader(&buf)
	for _, want := range cases {
		got, err := Read(r)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if got.Type != want.Type || got.Topic != want.Topic || !bytes.Equal(got.Data, want.Data) {
			t.Fatalf("got %+v want %+v", got, want)
		}
	}
}

func TestRejectsOversizedLength(t *testing.T) {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], MaxFrameSize+1)
	_, err := Read(bufio.NewReader(bytes.NewReader(hdr[:])))
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("want ErrFrameTooLarge, got %v", err)
	}
}

func TestRejectsEmptyFrame(t *testing.T) {
	_, err := Read(bufio.NewReader(bytes.NewReader([]byte{0, 0, 0, 0})))
	if !errors.Is(err, ErrEmptyFrame) {
		t.Fatalf("want ErrEmptyFrame, got %v", err)
	}
}

func TestRejectsTruncatedTopic(t *testing.T) {
	// length=4: type + topic-len(2) claiming 10 bytes + 1 byte only
	raw := []byte{0, 0, 0, 4, byte(TypePub), 0, 10, 'a'}
	_, err := Read(bufio.NewReader(bytes.NewReader(raw)))
	if !errors.Is(err, ErrShortPayload) {
		t.Fatalf("want ErrShortPayload, got %v", err)
	}
}

func TestInvalidTopics(t *testing.T) {
	for _, s := range []string{"", "has space", "tab\t", strings.Repeat("x", MaxTopicLen+1)} {
		if _, err := Encode(Frame{Type: TypeSub, Topic: s}); !errors.Is(err, ErrBadTopic) {
			t.Errorf("topic %q: want ErrBadTopic, got %v", s, err)
		}
	}
}

func TestUnknownType(t *testing.T) {
	_, err := Read(bufio.NewReader(bytes.NewReader([]byte{0, 0, 0, 1, 99})))
	if err == nil {
		t.Fatal("expected error for unknown type")
	}
}

func FuzzRead(f *testing.F) {
	b, _ := Encode(Frame{Type: TypePub, Topic: "x", Data: []byte("y")})
	f.Add(b)
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = Read(bufio.NewReader(bytes.NewReader(data))) // must not panic
	})
}
