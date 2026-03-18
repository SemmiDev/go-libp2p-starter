package protocol

import (
	"bytes"
	"io"
	"testing"
	"time"
)

// TestRoundTrip verifies that a message survives a write→read cycle
// without data loss or corruption.
func TestRoundTrip(t *testing.T) {
	original := Message{
		From:      "12D3KooWNzeutNDuGHZSDgqpT9NLt8jsGZLiqALBKi14ABdFVrHG",
		Text:      "hello, p2p world 🌍",
		Timestamp: time.Now().UTC().Truncate(time.Millisecond),
		Version:   1,
	}

	var buf bytes.Buffer
	if err := writeMessage(&buf, original); err != nil {
		t.Fatalf("writeMessage: %v", err)
	}

	got, err := readMessage(&buf)
	if err != nil {
		t.Fatalf("readMessage: %v", err)
	}

	if got.From != original.From {
		t.Errorf("From: got %q, want %q", got.From, original.From)
	}
	if got.Text != original.Text {
		t.Errorf("Text: got %q, want %q", got.Text, original.Text)
	}
	if got.Version != original.Version {
		t.Errorf("Version: got %d, want %d", got.Version, original.Version)
	}
}

// TestMultipleMessages ensures framing works when multiple messages
// are serialised back-to-back into the same byte stream (simulating
// a long-lived stream with many messages).
func TestMultipleMessages(t *testing.T) {
	texts := []string{"first", "second", "third — with unicode: こんにちは"}
	var buf bytes.Buffer

	for _, text := range texts {
		msg := Message{From: "peer1", Text: text, Version: 1}
		if err := writeMessage(&buf, msg); err != nil {
			t.Fatalf("writeMessage %q: %v", text, err)
		}
	}

	for i, want := range texts {
		got, err := readMessage(&buf)
		if err != nil {
			t.Fatalf("readMessage[%d]: %v", i, err)
		}
		if got.Text != want {
			t.Errorf("[%d] text: got %q, want %q", i, got.Text, want)
		}
	}
}

// TestEOFOnEmptyReader confirms readMessage returns io.EOF (not some
// other error) when the stream ends cleanly.
func TestEOFOnEmptyReader(t *testing.T) {
	_, err := readMessage(bytes.NewReader(nil))
	if err != io.EOF {
		t.Errorf("expected io.EOF on empty reader, got %v", err)
	}
}

// TestOversizeMessage checks that a claimed payload larger than
// maxMessageSize is rejected before allocating memory.
func TestOversizeMessage(t *testing.T) {
	var buf bytes.Buffer
	// Write a length prefix that claims 2 MiB (> maxMessageSize of 1 MiB)
	tooBig := uint32(2 << 20)
	buf.WriteByte(byte(tooBig >> 24))
	buf.WriteByte(byte(tooBig >> 16))
	buf.WriteByte(byte(tooBig >> 8))
	buf.WriteByte(byte(tooBig))

	_, err := readMessage(&buf)
	if err == nil {
		t.Error("expected error for oversized message, got nil")
	}
}

// TestEmptyText verifies that messages with empty text are valid.
func TestEmptyText(t *testing.T) {
	msg := Message{From: "peer", Text: "", Version: 1}
	var buf bytes.Buffer
	if err := writeMessage(&buf, msg); err != nil {
		t.Fatalf("writeMessage: %v", err)
	}
	got, err := readMessage(&buf)
	if err != nil {
		t.Fatalf("readMessage: %v", err)
	}
	if got.Text != "" {
		t.Errorf("expected empty text, got %q", got.Text)
	}
}
