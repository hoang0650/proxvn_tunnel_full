package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	httpproxy "proxvn/backend/internal/http"
	"proxvn/backend/internal/tunnel"
)

const streamIdle = 15 * time.Second
const streamMaxDuration = 30 * time.Minute
const streamWriteTimeout = 10 * time.Second

type incomingHTTPStream struct {
	events  chan tunnel.Message
	aborted chan struct{}
	once    sync.Once
}

func (s *incomingHTTPStream) abort() { s.once.Do(func() { close(s.aborted) }) }

func (session *clientSession) SupportsHTTPStreaming() bool { return session.httpStreaming }

// Only this registered control session can deliver messages to its own streams.
// The control decoder must never block waiting for a slow public viewer.
func (session *clientSession) receiveHTTPStreamMessage(msg tunnel.Message) {
	session.streamMu.Lock()
	stream := session.httpStreams[msg.ID]
	session.streamMu.Unlock()
	if stream == nil {
		return
	}
	if len(msg.Body) > tunnel.HTTPStreamChunkSize {
		stream.abort()
		return
	}
	select {
	case <-stream.aborted:
	case stream.events <- msg:
	default:
		stream.abort()
	}
}

func (w *jsonWriter) encodeStreamMessage(conn net.Conn, msg tunnel.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if conn != nil {
		if err := conn.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil {
			return err
		}
		defer conn.SetWriteDeadline(time.Time{})
	}
	return w.enc.Encode(msg)
}

func (session *clientSession) StreamHTTPRequest(parent context.Context, req *httpproxy.HTTPRequest, w http.ResponseWriter) (started bool, err error) {
	if !session.httpStreaming || session.state.Get() != tunnel.StateActive {
		return false, fmt.Errorf("streaming unavailable")
	}
	if atomic.AddInt64(&session.server.activeHTTPStreams, 1) > tunnel.HTTPStreamMaxTotal {
		atomic.AddInt64(&session.server.activeHTTPStreams, -1)
		return false, fmt.Errorf("stream limit reached")
	}
	defer atomic.AddInt64(&session.server.activeHTTPStreams, -1)
	stream := &incomingHTTPStream{events: make(chan tunnel.Message, 2), aborted: make(chan struct{})}
	session.streamMu.Lock()
	if session.httpStreams == nil {
		session.httpStreams = make(map[string]*incomingHTTPStream)
	}
	if len(session.httpStreams) >= tunnel.HTTPStreamMaxPerSession || session.httpStreams[req.ID] != nil {
		session.streamMu.Unlock()
		return false, fmt.Errorf("session stream limit reached")
	}
	session.httpStreams[req.ID] = stream
	session.streamMu.Unlock()
	// Cancellation is best effort; the client also has its own bounded lifetime/idle timeout.
	defer func() {
		session.streamMu.Lock()
		delete(session.httpStreams, req.ID)
		session.streamMu.Unlock()
		stream.abort()
		select {
		case <-session.done:
		default:
			_ = session.enc.encodeStreamMessage(session.conn, tunnel.Message{Type: tunnel.HTTPStreamCancel, ID: req.ID})
		}
	}()
	ctx, cancel := context.WithTimeout(parent, streamMaxDuration)
	defer cancel()
	if err := session.enc.encodeStreamMessage(session.conn, tunnel.Message{Type: tunnel.HTTPStreamRequest, ID: req.ID, Method: req.Method, Path: req.Path, Headers: req.Headers, Body: req.Body}); err != nil {
		return false, err
	}
	idle := time.NewTimer(streamIdle)
	defer idle.Stop()
	rc := http.NewResponseController(w)
	// HTTP server's normal 30s write deadline is absolute. Refresh it while streaming;
	// we retain a finite deadline per write so a stalled viewer cannot block a session.
	setDeadline := func() { _ = rc.SetWriteDeadline(time.Now().Add(streamWriteTimeout)) }
	var expected uint64 = 1
	for {
		select {
		case <-ctx.Done():
			return started, ctx.Err()
		case <-session.done:
			return started, fmt.Errorf("control session closed")
		case <-stream.aborted:
			return started, fmt.Errorf("invalid or excess stream messages")
		case <-idle.C:
			return started, fmt.Errorf("stream idle timeout")
		case msg := <-stream.events:
			idle.Stop()
			idle.Reset(streamIdle)
			switch msg.Type {
			case tunnel.HTTPStreamStart:
				if started || msg.StatusCode < 200 || msg.StatusCode > 599 || len(msg.Body) != 0 {
					return started, fmt.Errorf("invalid stream headers")
				}
				skip := map[string]bool{"connection": true, "transfer-encoding": true, "content-length": true, "keep-alive": true, "proxy-connection": true, "upgrade": true, "trailer": true, "te": true}
				for _, value := range strings.Split(msg.Headers["Connection"], ",") {
					skip[strings.ToLower(strings.TrimSpace(value))] = true
				}
				for k, v := range msg.Headers {
					if !skip[strings.ToLower(k)] {
						w.Header().Set(k, v)
					}
				}
				w.Header().Set("Cache-Control", "no-store")
				w.Header().Set("X-Accel-Buffering", "no")
				setDeadline()
				w.WriteHeader(msg.StatusCode)
				started = true
				if err := rc.Flush(); err != nil {
					return true, err
				}
			case tunnel.HTTPStreamChunk:
				if !started || msg.StreamSequence != expected || len(msg.Body) == 0 {
					return started, fmt.Errorf("invalid stream chunk")
				}
				setDeadline()
				if _, err := w.Write(msg.Body); err != nil {
					return true, err
				}
				if err := rc.Flush(); err != nil {
					return true, err
				}
				// One credit per written chunk, preventing unbounded buffering or out-of-order chunks.
				if err := session.enc.encodeStreamMessage(session.conn, tunnel.Message{Type: tunnel.HTTPStreamAck, ID: req.ID, StreamSequence: expected}); err != nil {
					return true, err
				}
				expected++
			case tunnel.HTTPStreamEnd:
				if msg.Error != "" {
					return started, fmt.Errorf("upstream stream ended")
				}
				if !started {
					return false, fmt.Errorf("stream ended before headers")
				}
				return true, nil
			default:
				return started, fmt.Errorf("unexpected stream message")
			}
		}
	}
}
