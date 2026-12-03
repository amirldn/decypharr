package manager

import (
	"bytes"
	"io"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
)

// deadHost accepts TCP connections and closes them at once, like a CDN node
// that drops the TLS handshake.
func deadHost(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var accepts atomic.Int64
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			_ = c.Close()
		}
	}()
	return "http://" + ln.Addr().String() + "/file", &accepts
}

func TestSessionSwapsLinkAfterCDNNodeFailsToOpenTwice(t *testing.T) {
	data := testPattern(256 << 10)
	cdn := newFakeCDN(data)
	good := startCDN(t, cdn)
	dead, accepts := deadHost(t)
	deadURL, _ := url.Parse(dead)

	var link atomic.Value
	link.Store(dead)
	var refreshes atomic.Int64
	tr := testTransport(good.Client(), &link, &refreshes, func() { link.Store(cdn.url(good, "")) })
	var mu sync.Mutex
	var cooled []string
	tr.noteSlow = func(host string, _ float64) {
		mu.Lock()
		cooled = append(cooled, host)
		mu.Unlock()
	}

	s := newTestSession(t, tr, int64(len(data)))
	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("byte mismatch: got %d bytes", len(got))
	}
	if refreshes.Load() != 1 {
		t.Fatalf("refreshes = %d, want 1", refreshes.Load())
	}
	// One immediate retry on the same link (a blip), then the swap.
	if n := accepts.Load(); n < 2 || n > 3 {
		t.Fatalf("dead node was tried %d times, want 2 (3 with a keep-alive retry)", n)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(cooled) != 1 || cooled[0] != deadURL.Host {
		t.Fatalf("cooled hosts = %v, want [%s]", cooled, deadURL.Host)
	}
}
