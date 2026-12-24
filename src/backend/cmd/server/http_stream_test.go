package main

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	httpproxy "proxvn/backend/internal/http"
	"proxvn/backend/internal/tunnel"
)

func TestHTTPStreamingNegotiationFirstChunkAndCancel(t *testing.T) {
	s := sessionServer("test-token")
	c, reg, done := registerPipe(t, s, tunnel.Message{Type: "register", Protocol: "http", ClientID: "test", RegistrationToken: "test-token", HTTPStreaming: true})
	defer func() { c.Close(); <-done }()
	if !reg.HTTPStreaming {
		t.Fatal("negotiated capability missing")
	}
	session := s.getClient(reg.ClientID)
	if session == nil {
		t.Fatal("no registered session")
	}
	// Wait for the registration handshake to transition to active.
	deadline := time.Now().Add(time.Second)
	for session.state.Get() != tunnel.StateActive && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	const id = "stream-test"
	forwardErr := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := session.StreamHTTPRequest(r.Context(), &httpproxy.HTTPRequest{ID: id, Method: "GET", Path: "/stream"}, w)
		forwardErr <- err
	}))
	defer srv.Close()
	peerError := make(chan error, 1)
	afterFirst := make(chan struct{})
	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		dec := tunnel.NewDecoder(c)
		enc := tunnel.NewEncoder(c)
		var msg tunnel.Message
		if err := dec.Decode(&msg); err != nil {
			peerError <- err
			return
		}
		if msg.Type != tunnel.HTTPStreamRequest || msg.ID != id {
			peerError <- io.ErrUnexpectedEOF
			return
		}
		if err := enc.Encode(tunnel.Message{Type: tunnel.HTTPStreamStart, ID: id, StatusCode: 200, Headers: map[string]string{"Content-Type": "multipart/x-mixed-replace; boundary=frame"}}); err != nil {
			peerError <- err
			return
		}
		if err := enc.Encode(tunnel.Message{Type: tunnel.HTTPStreamChunk, ID: id, StreamSequence: 1, Body: []byte("first\n")}); err != nil {
			peerError <- err
			return
		}
		if err := dec.Decode(&msg); err != nil {
			peerError <- err
			return
		}
		if msg.Type != tunnel.HTTPStreamAck || msg.StreamSequence != 1 {
			peerError <- io.ErrUnexpectedEOF
			return
		}
		<-afterFirst
		if err := enc.Encode(tunnel.Message{Type: tunnel.HTTPStreamChunk, ID: id, StreamSequence: 2, Body: []byte("second\n")}); err != nil {
			peerError <- err
			return
		}
		if err := dec.Decode(&msg); err != nil {
			peerError <- err
			return
		}
		if msg.Type != tunnel.HTTPStreamAck || msg.StreamSequence != 2 {
			peerError <- io.ErrUnexpectedEOF
			return
		}
		if err := dec.Decode(&msg); err != nil {
			peerError <- err
			return
		}
		if msg.Type != tunnel.HTTPStreamCancel || msg.ID != id {
			peerError <- io.ErrUnexpectedEOF
			return
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if !strings.Contains(resp.Header.Get("Content-Type"), "boundary=frame") {
		t.Fatal("multipart content type not forwarded")
	}
	reader := bufio.NewReader(resp.Body)
	first, err := reader.ReadString('\n')
	if err != nil || first != "first\n" {
		t.Fatalf("first chunk not delivered while upstream remains open: %q %v", first, err)
	}
	close(afterFirst)
	second, err := reader.ReadString('\n')
	if err != nil || second != "second\n" {
		t.Fatalf("second chunk mismatch %q %v", second, err)
	}
	cancel()
	resp.Body.Close()
	select {
	case <-peerDone:
	case e := <-peerError:
		t.Fatal(e)
	case <-time.After(3 * time.Second):
		t.Fatal("client did not receive cancel")
	}
	select {
	case e := <-peerError:
		t.Fatal(e)
	default:
	}
	select {
	case <-forwardErr:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not finish")
	}
	if atomic.LoadInt64(&s.activeHTTPStreams) != 0 {
		t.Fatal("leaked active stream")
	}
}

func TestHTTPStreamIsolationAndBoundedQueue(t *testing.T) {
	stream := &incomingHTTPStream{events: make(chan tunnel.Message, 2), aborted: make(chan struct{})}
	owner := &clientSession{httpStreams: map[string]*incomingHTTPStream{"shared": stream}}
	stranger := &clientSession{}
	stranger.receiveHTTPStreamMessage(tunnel.Message{Type: tunnel.HTTPStreamChunk, ID: "shared", Body: []byte("foreign")})
	select {
	case <-stream.events:
		t.Fatal("foreign session injected chunk")
	default:
	}
	owner.receiveHTTPStreamMessage(tunnel.Message{Type: tunnel.HTTPStreamChunk, ID: "shared", Body: make([]byte, tunnel.HTTPStreamChunkSize+1)})
	select {
	case <-stream.aborted:
	default:
		t.Fatal("oversize chunk not rejected")
	}
	queue := &incomingHTTPStream{events: make(chan tunnel.Message, 2), aborted: make(chan struct{})}
	owner.httpStreams["queue"] = queue
	for i := 0; i < 3; i++ {
		owner.receiveHTTPStreamMessage(tunnel.Message{Type: tunnel.HTTPStreamChunk, ID: "queue", Body: []byte("chunk")})
	}
	select {
	case <-queue.aborted:
	default:
		t.Fatal("unbounded queue")
	}
}
