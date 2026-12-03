package request

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// apiOnly serializes requests to the given server's host only.
func apiOnly(t *testing.T, api *httptest.Server) func(*http.Request) bool {
	t.Helper()
	u, err := url.Parse(api.URL)
	if err != nil {
		t.Fatal(err)
	}
	return func(r *http.Request) bool { return r.URL.Host == u.Host }
}

// startSlowAPI starts an API request that holds its response headers until
// release is closed, and returns once the request is on the wire (holding
// wireMu).
func startSlowAPI(t *testing.T, gate *Throttle, api *httptest.Server, inAPI <-chan struct{}) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := New(WithThrottle(gate), WithMaxRetries(0)).Get(api.URL)
		if err == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-inAPI:
	case <-time.After(5 * time.Second):
		t.Fatal("API request never reached the server")
	}
	return done
}

func newSlowAPI() (*httptest.Server, chan struct{}, chan struct{}) {
	inAPI := make(chan struct{}, 1)
	release := make(chan struct{})
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inAPI <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	return api, inAPI, release
}

func cdnRead(t *testing.T, gate *Throttle, cdn *httptest.Server) (time.Duration, error) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, cdn.URL+"/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	resp, err := gate.Do(&http.Client{}, req)
	if err == nil {
		resp.Body.Close()
	}
	return time.Since(start), err
}

func TestCDNReadDoesNotWaitBehindSlowAPICall(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	api, inAPI, release := newSlowAPI()
	defer api.Close()
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
	}))
	defer cdn.Close()

	gate := NewThrottle(3, time.Minute, 5*time.Minute, zerolog.Nop())
	gate.UseSerializedMatch(apiOnly(t, api))
	apiDone := startSlowAPI(t, gate, api, inAPI)

	took, err := cdnRead(t, gate, cdn)
	close(release)
	<-apiDone
	if err != nil {
		t.Fatalf("CDN read failed: %v", err)
	}
	if took > time.Second {
		t.Fatalf("CDN read waited %s behind an in-flight API call", took)
	}
	gate.mu.Lock()
	reads, requests := gate.reads, gate.requests
	gate.mu.Unlock()
	if reads != 1 || requests != 2 {
		t.Fatalf("counters: reads=%d requests=%d, want 1 and 2", reads, requests)
	}
}

func TestCDNReadStillSerializedWithoutMatch(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	api, inAPI, release := newSlowAPI()
	defer api.Close()
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
	}))
	defer cdn.Close()

	gate := NewThrottle(3, time.Minute, 5*time.Minute, zerolog.Nop())
	apiDone := startSlowAPI(t, gate, api, inAPI)

	readDone := make(chan time.Duration, 1)
	go func() {
		took, _ := cdnRead(t, gate, cdn)
		readDone <- took
	}()
	select {
	case <-readDone:
		t.Fatal("without a serialized match the CDN read should wait for wireMu")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	<-apiDone
	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("CDN read never completed after the API call finished")
	}
}

func TestCDNReadLeavesGateJournalAlone(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	path := filepath.Join(t.TempDir(), "gate", "state.json")
	var seen atomic.Value
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := os.ReadFile(path)
		seen.Store(string(b))
		w.WriteHeader(http.StatusPartialContent)
	}))
	defer cdn.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()

	gate := NewThrottle(3, time.Minute, 5*time.Minute, zerolog.Nop())
	if err := gate.WithPersistentState(path); err != nil {
		t.Fatal(err)
	}
	gate.UseSerializedMatch(apiOnly(t, api))
	// One API call so the journal exists and reads idle.
	resp, err := New(WithThrottle(gate)).Get(api.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	before, _ := os.ReadFile(path)
	if !strings.Contains(string(before), "idle") {
		t.Fatalf("journal after API call = %q, want idle", before)
	}
	if _, err := cdnRead(t, gate, cdn); err != nil {
		t.Fatal(err)
	}
	if got, _ := seen.Load().(string); strings.Contains(got, "pending") {
		t.Fatalf("CDN read marked the gate journal pending: %q", got)
	}
}

func TestCDN429StillTripsCircuitAndIsJournaled(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	path := filepath.Join(t.TempDir(), "gate", "state.json")
	var calls atomic.Int64
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer cdn.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()

	gate := NewThrottle(1, time.Minute, 5*time.Minute, zerolog.Nop())
	if err := gate.WithPersistentState(path); err != nil {
		t.Fatal(err)
	}
	gate.UseSerializedMatch(apiOnly(t, api))

	_, err := cdnRead(t, gate, cdn)
	if e := BackpressureError(err); e == nil || e.RetryAfter <= 0 {
		t.Fatalf("CDN 429 should return backpressure with a deadline, got %v", err)
	}
	b, _ := os.ReadFile(path)
	if !strings.Contains(string(b), "blocked") {
		t.Fatalf("journal after CDN 429 = %q, want blocked", b)
	}
	if err := gate.Before(); BackpressureError(err) == nil {
		t.Fatal("circuit should be open after a CDN 429")
	}
	// API calls are refused during the cooldown without touching the wire.
	if _, err := New(WithThrottle(gate)).Get(api.URL); BackpressureError(err) == nil {
		t.Fatalf("API call during cooldown should fail fast, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("CDN calls = %d, want 1", calls.Load())
	}
}
