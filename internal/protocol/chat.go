// Package protocol implements the /p2p-node/chat/1.0.0 stream protocol.
//
// # Wire format
//
// Each message is a length-prefixed JSON frame:
//
//	┌──────────────┬──────────────────────────┐
//	│  4 bytes     │  N bytes                 │
//	│  uint32 BE   │  UTF-8 JSON payload      │
//	│  (length N)  │                          │
//	└──────────────┴──────────────────────────┘
//
// Length-prefix framing was chosen over newline-delimited because:
//   - payloads may contain embedded newlines (rich text, code snippets)
//   - boundary detection is O(1) with no escaping
//   - trivially extensible to binary payloads in future versions
package protocol

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"time"

	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

var log = logging.Logger("p2p-node/protocol")

const (
	// maxMessageSize guards against memory exhaustion from malformed/malicious frames.
	maxMessageSize = 1 << 20 // 1 MiB

	// readDeadline is reset before every frame read on an open stream.
	readDeadline = 30 * time.Second
)

// Message is the wire format for a single chat message.
type Message struct {
	From      string    `json:"from"`      // sender PeerID (string)
	Text      string    `json:"text"`      // message body
	Timestamp time.Time `json:"timestamp"` // wall-clock time (informational)
	Version   int       `json:"version"`   // protocol version; currently 1
}

// MessageHandler is invoked for every successfully decoded inbound message.
// Implementations must not block for extended periods; spawn goroutines
// for slow work.
type MessageHandler func(msg Message)

// ChatService registers and serves the chat stream protocol on a host.
type ChatService struct {
	host       host.Host
	protocolID protocol.ID
	onMessage  MessageHandler
}

// NewChatService registers the stream handler and returns a ready service.
func NewChatService(h host.Host, protoID string, onMessage MessageHandler) *ChatService {
	svc := &ChatService{
		host:       h,
		protocolID: protocol.ID(protoID),
		onMessage:  onMessage,
	}
	h.SetStreamHandler(svc.protocolID, svc.handleStream)
	log.Infof("registered handler for %s", protoID)
	return svc
}

// Send opens a new stream to target and transmits text.
// The caller must ensure target is connected (host.Connect succeeded).
func (s *ChatService) Send(ctx context.Context, target peer.ID, text string) error {
	stream, err := s.host.NewStream(ctx, target, s.protocolID)
	if err != nil {
		return fmt.Errorf("open stream → %s: %w", target, err)
	}
	defer stream.Close() //nolint:errcheck

	msg := Message{
		From:      s.host.ID().String(),
		Text:      text,
		Timestamp: time.Now().UTC(),
		Version:   1,
	}
	if err := writeMessage(stream, msg); err != nil {
		_ = stream.Reset()
		return fmt.Errorf("write → %s: %w", target, err)
	}
	log.Debugf("sent %q → %s", text, target)
	return nil
}

// Broadcast sends text to every currently connected peer that speaks our
// protocol. Individual send errors are logged and skipped.
func (s *ChatService) Broadcast(ctx context.Context, text string) {
	for _, pid := range s.host.Network().Peers() {
		if err := s.Send(ctx, pid, text); err != nil {
			log.Debugf("broadcast skip %s: %v", pid, err)
		}
	}
}

// handleStream is invoked by the host for each inbound stream.
// It reads frames until EOF or error, dispatching each to onMessage.
func (s *ChatService) handleStream(stream network.Stream) {
	defer stream.Close() //nolint:errcheck

	remote := stream.Conn().RemotePeer()
	log.Debugf("inbound stream from %s", remote)

	r := bufio.NewReader(stream)
	for {
		_ = stream.SetReadDeadline(time.Now().Add(readDeadline))

		msg, err := readMessage(r)
		if err != nil {
			if err != io.EOF {
				log.Debugf("read %s: %v", remote, err)
			}
			return
		}
		s.onMessage(msg)
	}
}

// writeMessage serialises msg as JSON and prepends its 4-byte length.
func writeMessage(w io.Writer, msg Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	if len(data) > maxMessageSize {
		return fmt.Errorf("message too large (%d B > %d B)", len(data), maxMessageSize)
	}

	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(data)))
	if _, err := w.Write(hdr[:]); err != nil {
		return fmt.Errorf("write header: %w", err)
	}
	if _, err := w.Write(data); err != nil {
		return fmt.Errorf("write body: %w", err)
	}
	return nil
}

// readMessage reads a length-prefixed JSON frame from r.
// Returns io.EOF when the stream ends cleanly.
func readMessage(r io.Reader) (Message, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Message{}, err // propagates io.EOF cleanly
	}

	size := binary.BigEndian.Uint32(hdr[:])
	if size > maxMessageSize {
		return Message{}, fmt.Errorf("frame too large: %d B (max %d B)", size, maxMessageSize)
	}

	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return Message{}, fmt.Errorf("read body: %w", err)
	}

	var msg Message
	if err := json.Unmarshal(buf, &msg); err != nil {
		return Message{}, fmt.Errorf("unmarshal: %w", err)
	}
	return msg, nil
}
