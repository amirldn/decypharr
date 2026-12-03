package manager

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
)

// wrongFileServer serves content of a different length than the session's
// file, the way TorBox served S03E04 (2,380,137,255 bytes) for a stale
// "S02E02" file id (2,380,319,512 bytes) after it renumbered the pack.
func wrongFileServer(t *testing.T, content []byte, requests *atomic.Int64) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.ServeContent(w, r, "f.mkv", time.Time{}, bytes.NewReader(content))
	}))
	t.Cleanup(server.Close)
	return server
}

func mismatchTransport(server *httptest.Server, size int64, mismatches *atomic.Int64) *httpTransport {
	return &httpTransport{
		client: server.Client(),
		size:   size,
		getLink: func(context.Context) (types.DownloadLink, error) {
			return types.DownloadLink{DownloadLink: server.URL, Filename: "f.mkv"}, nil
		},
		refresh: func(context.Context, types.DownloadLink) (types.DownloadLink, error) {
			return types.DownloadLink{DownloadLink: server.URL, Filename: "f.mkv"}, nil
		},
		onSizeMismatch: func(served int64) { mismatches.Add(1) },
	}
}

func TestSessionRejectsLinkServingADifferentSizedFile(t *testing.T) {
	cases := []struct {
		name           string
		served, size   int64
		offset, toRead int64
	}{
		// Edge-cache tail fill: the wrong file is shorter than the tail
		// start, which used to fail with "tail: 416".
		{"tail past wrong file's end", 10, 20, 16, 4},
		// Edge-cache head fill of a movie whose stale id named a 31-byte
		// RARBG.txt: short body, resume at byte 31, "head: 416".
		{"head longer than wrong file", 10, 20, 0, 16},
		// The wrong file is larger: the old code streamed its bytes as if
		// they were the requested episode.
		{"wrong file larger", 30, 20, 0, 4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var requests, mismatches atomic.Int64
			server := wrongFileServer(t, bytes.Repeat([]byte{'x'}, int(c.served)), &requests)
			s := newSession(context.Background(), mismatchTransport(server, c.size, &mismatches), c.size, c.offset)
			defer s.Close()
			_, err := io.ReadFull(s, make([]byte, c.toRead))
			lerr := link.GetLinkError(err)
			if lerr == nil || lerr.Code != "size_mismatch" {
				t.Fatalf("want size_mismatch link error, got %v", err)
			}
			if !lerr.IsPermanent() {
				t.Fatal("size mismatch must not enter the retry ladder")
			}
			if requests.Load() != 1 {
				t.Fatalf("made %d requests, want 1", requests.Load())
			}
			if mismatches.Load() != 1 {
				t.Fatalf("placement resync requested %d times, want 1", mismatches.Load())
			}
		})
	}
}

func TestSessionAcceptsLinkServingTheExpectedSize(t *testing.T) {
	var requests, mismatches atomic.Int64
	content := []byte("0123456789abcdefghij")
	server := wrongFileServer(t, content, &requests)
	for _, offset := range []int64{0, 16} {
		s := newSession(context.Background(), mismatchTransport(server, int64(len(content)), &mismatches), int64(len(content)), offset)
		got, err := io.ReadAll(s)
		s.Close()
		if err != nil || string(got) != string(content[offset:]) {
			t.Fatalf("offset %d: got %q, %v", offset, got, err)
		}
	}
	if mismatches.Load() != 0 {
		t.Fatal("matching size reported as mismatch")
	}
}
