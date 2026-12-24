package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"proxvn/backend/internal/tunnel"
)

const streamIdle = 15 * time.Second
const streamMaxDuration = 30 * time.Minute

type outgoingHTTPStream struct {
	cancel context.CancelFunc
	ack    chan uint64
}

func (w *jsonWriter) encodeStreamMessage(conn net.Conn, msg tunnel.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if conn != nil {
		if err := conn.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		defer conn.SetWriteDeadline(time.Time{})
	}
	return w.enc.Encode(msg)
}

func (c *client) startHTTPStream(msg tunnel.Message, enc *jsonWriter, conn net.Conn, done <-chan struct{}) {
	if c.protocol != "http" || enc == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), streamMaxDuration)
	stream := &outgoingHTTPStream{cancel: cancel, ack: make(chan uint64, 1)}
	c.streamMu.Lock()
	if c.httpStreams == nil {
		c.httpStreams = make(map[string]*outgoingHTTPStream)
	}
	if c.httpStreams[msg.ID] != nil || len(c.httpStreams) >= tunnel.HTTPStreamMaxPerSession {
		c.streamMu.Unlock()
		cancel()
		_ = enc.encodeStreamMessage(conn, tunnel.Message{Type: tunnel.HTTPStreamEnd, ID: msg.ID, Error: "stream limit reached"})
		return
	}
	c.httpStreams[msg.ID] = stream
	c.streamMu.Unlock()
	go func() {
		select {
		case <-done:
			cancel()
		case <-ctx.Done():
		}
	}()
	go func() {
		defer cancel()
		defer func() {
			c.streamMu.Lock()
			if c.httpStreams[msg.ID] == stream {
				delete(c.httpStreams, msg.ID)
			}
			c.streamMu.Unlock()
		}()
		// Capture the writer/connection of this exact registration. Do not use the
		// queued control-message helper: a reconnect must never replay old video.
		send := func(m tunnel.Message) error { return enc.encodeStreamMessage(conn, m) }
		if err := c.forwardHTTPStream(ctx, stream, msg, send); err != nil && ctx.Err() == nil {
			_ = send(tunnel.Message{Type: tunnel.HTTPStreamEnd, ID: msg.ID, Error: "upstream stream unavailable"})
		}
	}()
}

func (c *client) ackHTTPStream(msg tunnel.Message) {
	c.streamMu.Lock()
	stream := c.httpStreams[msg.ID]
	c.streamMu.Unlock()
	if stream == nil {
		return
	}
	select {
	case stream.ack <- msg.StreamSequence:
	default:
		stream.cancel()
	}
}
func (c *client) cancelHTTPStream(id string) {
	c.streamMu.Lock()
	stream := c.httpStreams[id]
	c.streamMu.Unlock()
	if stream != nil {
		stream.cancel()
	}
}
func (c *client) cancelAllHTTPStreams() {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	for _, stream := range c.httpStreams {
		stream.cancel()
	}
	c.httpStreams = nil
}

func (c *client) forwardHTTPStream(ctx context.Context, stream *outgoingHTTPStream, msg tunnel.Message, send func(tunnel.Message) error) error {
	if msg.Method != http.MethodGet || !strings.HasPrefix(msg.Path, "/") || strings.HasPrefix(msg.Path, "//") {
		return fmt.Errorf("invalid stream request")
	}
	scheme := "http"
	if strings.HasSuffix(c.localAddr, ":443") {
		scheme = "https"
	}
	req, err := http.NewRequestWithContext(ctx, msg.Method, fmt.Sprintf("%s://%s%s", scheme, c.localAddr, msg.Path), bytes.NewReader(msg.Body))
	if err != nil {
		return err
	}
	for k, v := range msg.Headers {
		req.Header.Set(k, v)
	}
	// The stream request targets the same explicitly configured local backend.
	// Do not follow redirects to other origins or relax local HTTPS verification.
	host, _, _ := net.SplitHostPort(c.localAddr)
	if host == "localhost" || net.ParseIP(host) != nil && net.ParseIP(host).IsLoopback() {
		req.Host = "localhost"
	} else {
		req.Host = c.localAddr
	}
	tr := &http.Transport{ResponseHeaderTimeout: streamIdle, DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	headers := make(map[string]string)
	for k, v := range resp.Header {
		headers[k] = strings.Join(v, ", ")
	}
	if err := send(tunnel.Message{Type: tunnel.HTTPStreamStart, ID: msg.ID, StatusCode: resp.StatusCode, Headers: headers}); err != nil {
		return err
	}
	atomic.AddUint64(&c.bytesDown, uint64(len(msg.Body)))
	// Cancel a blocked Body.Read even before the end of the maximum stream lifetime.
	idle := time.AfterFunc(streamIdle, stream.cancel)
	defer idle.Stop()
	buf := make([]byte, tunnel.HTTPStreamChunkSize)
	var seq uint64
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			idle.Stop()
			seq++
			if err := send(tunnel.Message{Type: tunnel.HTTPStreamChunk, ID: msg.ID, StreamSequence: seq, Body: buf[:n]}); err != nil {
				return err
			}
			// Never have more than one outstanding chunk across the wire.
			timer := time.NewTimer(streamIdle)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
				return fmt.Errorf("stream acknowledgement timeout")
			case ack := <-stream.ack:
				timer.Stop()
				if ack != seq {
					return fmt.Errorf("invalid acknowledgement")
				}
			}
			atomic.AddUint64(&c.bytesUp, uint64(n))
			idle.Reset(streamIdle)
		}
		if readErr != nil {
			if readErr == io.EOF {
				return send(tunnel.Message{Type: tunnel.HTTPStreamEnd, ID: msg.ID})
			}
			return readErr
		}
	}
}
