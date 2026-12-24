package http

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"testing"
)

type mockLeaseClient struct{ id, key string }

func (c *mockLeaseClient) GetID() string  { return c.id }
func (c *mockLeaseClient) GetKey() string { return c.key }
func (c *mockLeaseClient) SendHTTPRequest(r *HTTPRequest) (*HTTPResponse, error) {
	return &HTTPResponse{StatusCode: http.StatusOK, Body: []byte(c.id)}, nil
}

func TestConcurrentSessionAllocationAndRouting(t *testing.T) {
	p := NewHTTPProxyServer("", "", "tunnel.example.test", 443)
	const n = 64
	labels := make([]string, n)
	clients := make([]*mockLeaseClient, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		i := i
		clients[i] = &mockLeaseClient{id: fmt.Sprintf("session-%d", i), key: fmt.Sprintf("key-%d", i)}
		wg.Add(1)
		go func() {
			defer wg.Done()
			label, err := p.AllocateClient(clients[i])
			if err != nil {
				t.Errorf("allocate: %v", err)
				return
			}
			labels[i] = label
		}()
	}
	wg.Wait()
	seen := map[string]bool{}
	valid := regexp.MustCompile(`^[a-f0-9]{32}$`)
	for i, label := range labels {
		if !valid.MatchString(label) || seen[label] {
			t.Fatalf("invalid or duplicate label %q", label)
		}
		seen[label] = true
		rr := httptest.NewRecorder()
		p.handleRequest(rr, httptest.NewRequest("GET", "https://"+label+".tunnel.example.test/health", nil))
		if rr.Code != 200 || rr.Body.String() != clients[i].id {
			t.Fatalf("wrong client %d: %d %q", i, rr.Code, rr.Body.String())
		}
	}
	if p.UnregisterClient(labels[0], clients[1]) {
		t.Fatal("foreign session revoked route")
	}
	if !p.UnregisterClient(labels[0], clients[0]) {
		t.Fatal("owner could not retire route")
	}
	for _, host := range []string{labels[0] + ".tunnel.example.test", "unused.tunnel.example.test"} {
		rr := httptest.NewRecorder()
		p.handleRequest(rr, httptest.NewRequest("GET", "https://"+host+"/health", nil))
		if rr.Code != 404 {
			t.Fatalf("unknown host %q routed: %d", host, rr.Code)
		}
	}
	rr := httptest.NewRecorder()
	p.handleRequest(rr, httptest.NewRequest("GET", "https://"+labels[1]+".tunnel.example.test/health", nil))
	if rr.Code != 200 || rr.Body.String() != clients[1].id {
		t.Fatal("retiring session affected another")
	}
	next, err := p.AllocateClient(clients[0])
	if err != nil || seen[next] {
		t.Fatalf("retired label was reused: %q %v", next, err)
	}
}

func TestRejectForeignAndMultiLabelHosts(t *testing.T) {
	p := NewHTTPProxyServer("", "", "tunnel.example.test", 443)
	for _, host := range []string{"a.b.tunnel.example.test", "a.tunnel.example.test.evil.test", "-a.tunnel.example.test", "a-.tunnel.example.test"} {
		rr := httptest.NewRecorder()
		p.handleRequest(rr, httptest.NewRequest("GET", "https://"+host+"/", nil))
		if rr.Code != 400 {
			t.Fatalf("invalid host %q status %d", host, rr.Code)
		}
	}
}

func TestLegacyClientDoesNotReceiveUnboundedMJPEGRequest(t *testing.T) {
	p := NewHTTPProxyServer("", "", "tunnel.example.test", 443)
	label, err := p.AllocateClient(&mockLeaseClient{id: "legacy", key: "legacy"})
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	p.handleRequest(rr, httptest.NewRequest("GET", "https://"+label+".tunnel.example.test/stream", nil))
	if rr.Code != http.StatusNotImplemented {
		t.Fatalf("legacy streaming response=%d", rr.Code)
	}
	rr = httptest.NewRecorder()
	p.handleRequest(rr, httptest.NewRequest("GET", "https://"+label+".tunnel.example.test/health", nil))
	if rr.Code != 200 || rr.Body.String() != "legacy" {
		t.Fatal("ordinary HTTP regressed")
	}
}
