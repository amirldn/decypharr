package qbit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func setCategoryFixture(t *testing.T) *manager.Manager {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	mgr := manager.New()
	t.Cleanup(func() { _ = mgr.Stop() })
	for _, h := range []string{"aaaa", "bbbb", "cccc"} {
		if err := mgr.Queue().Add(&storage.Entry{InfoHash: h, Name: h, Category: "sonarr"}); err != nil {
			t.Fatal(err)
		}
	}
	return mgr
}

func setCategory(t *testing.T, mgr *manager.Manager, hashes []string) int {
	t.Helper()
	ctx := context.WithValue(context.Background(), categoryKey, "moved")
	ctx = context.WithValue(ctx, hashesKey, hashes)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v2/torrents/setCategory", nil).WithContext(ctx)
	(&QBit{manager: mgr}).handleSetCategory(rec, req)
	return rec.Code
}

func categories(t *testing.T, mgr *manager.Manager) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, h := range []string{"aaaa", "bbbb", "cccc"} {
		e, err := mgr.Queue().GetTorrent(h)
		if err != nil {
			t.Fatal(err)
		}
		out[h] = e.Category
	}
	return out
}

func TestSetCategoryOnlyTouchesListedHashes(t *testing.T) {
	mgr := setCategoryFixture(t)
	if code := setCategory(t, mgr, []string{"BBBB"}); code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	got := categories(t, mgr)
	want := map[string]string{"aaaa": "sonarr", "bbbb": "moved", "cccc": "sonarr"}
	for h, c := range want {
		if got[h] != c {
			t.Fatalf("categories = %v, want %v", got, want)
		}
	}
}

func TestSetCategoryAllAndEmpty(t *testing.T) {
	mgr := setCategoryFixture(t)
	if code := setCategory(t, mgr, nil); code != http.StatusBadRequest {
		t.Fatalf("no hashes: status = %d, want 400", code)
	}
	for h, c := range categories(t, mgr) {
		if c != "sonarr" {
			t.Fatalf("no-hash call changed %s to %s", h, c)
		}
	}
	if code := setCategory(t, mgr, []string{"all"}); code != http.StatusOK {
		t.Fatalf("all: status = %d", code)
	}
	for h, c := range categories(t, mgr) {
		if c != "moved" {
			t.Fatalf("all: %s = %s, want moved", h, c)
		}
	}
}
