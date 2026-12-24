package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"proxvn/backend/internal/tunnel"
)

func TestForwardHTTPStreamDeliversIncrementallyWithCredit(t *testing.T) {
	releaseSecond := make(chan struct{})
	localClosed := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(localClosed)
		if r.Header.Get("x-agent-token") != "test-token" {
			http.Error(w, "unauthorized", 401)
			return
		}
		w.Header().Set("Content-Type", "multipart/x-mixed-replace; boundary=frame")
		_, _ = w.Write([]byte("first"))
		w.(http.Flusher).Flush()
		select {
		case <-releaseSecond:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte("second"))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()
	c := &client{protocol: "http", localAddr: strings.TrimPrefix(srv.URL, "http://")}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := &outgoingHTTPStream{cancel: cancel, ack: make(chan uint64, 1)}
	events := make(chan tunnel.Message, 4)
	done := make(chan error, 1)
	go func() {
		done <- c.forwardHTTPStream(ctx, stream, tunnel.Message{Type: tunnel.HTTPStreamRequest, ID: "test", Method: "GET", Path: "/stream", Headers: map[string]string{"x-agent-token": "test-token"}}, func(m tunnel.Message) error {
			m.Body = append([]byte(nil), m.Body...)
			events <- m
			return nil
		})
	}()
	next := func() tunnel.Message {
		t.Helper()
		select {
		case e := <-events:
			return e
		case <-ctx.Done():
			t.Fatal("stream timeout")
			return tunnel.Message{}
		}
	}
	if m := next(); m.Type != tunnel.HTTPStreamStart || m.StatusCode != 200 {
		t.Fatalf("start=%+v", m)
	}
	first := next()
	if first.Type != tunnel.HTTPStreamChunk || first.StreamSequence != 1 || string(first.Body) != "first" {
		t.Fatalf("bad first chunk %+v", first)
	}
	close(releaseSecond)
	select {
	case m := <-events:
		t.Fatalf("chunk sent without credit: %+v", m)
	case <-time.After(80 * time.Millisecond):
	}
	stream.ack <- 1
	second := next()
	if second.StreamSequence != 2 || string(second.Body) != "second" {
		t.Fatalf("bad second chunk %+v", second)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt stream")
	}
	select {
	case <-localClosed:
	case <-time.After(time.Second):
		t.Fatal("local HTTP request not cancelled")
	}
}
