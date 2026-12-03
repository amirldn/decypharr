package manager

import (
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/edgecache"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type listingProvider struct{ debrid.Client }

func (listingProvider) UpdateTorrent(*types.Torrent) error { return nil }

// renumberedEntry mirrors the stored Korra pack on 2026-12-03: decypharr
// still held TorBox's pre-24-Nov file ids, so S02E02 pointed at file 32,
// which TorBox now serves as S03E04.
func renumberedEntry() *storage.Entry {
	added := time.Now().Add(-30 * 24 * time.Hour)
	return &storage.Entry{
		InfoHash:       "58ae5ab4",
		Name:           "The.Legend.Of.Korra.S01-S04",
		ActiveProvider: "torbox",
		CreatedAt:      added,
		AddedOn:        added,
		Files: map[string]*storage.File{
			"S02E02.mkv": {Name: "S02E02.mkv", Size: 2380319512, InfoHash: "58ae5ab4"},
			"S03E04.mkv": {Name: "S03E04.mkv", Size: 2380137255, InfoHash: "58ae5ab4"},
			"S01E01.mkv": {Name: "S01E01.mkv", Size: 1597347194, InfoHash: "58ae5ab4"},
		},
		Providers: map[string]*storage.ProviderEntry{"torbox": {
			Provider: "torbox", ID: "115713421", AddedAt: added, Status: types.TorrentStatusDownloaded,
			Files: map[string]*storage.ProviderFile{
				"S02E02.mkv": {Id: "32", Link: "torbox://115713421/32"},
				"S03E04.mkv": {Id: "46", Link: "torbox://115713421/46"},
				"S01E01.mkv": {Id: "8", Link: "torbox://115713421/8"},
			},
		}},
	}
}

func renumberedRemote() *types.Torrent {
	file := func(name, id string, size int64) types.File {
		return types.File{Name: name, Id: id, Size: size, Link: "torbox://115713421/" + id, TorrentId: "115713421"}
	}
	return &types.Torrent{
		Id: "115713421", InfoHash: "58ae5ab4", Name: "The.Legend.Of.Korra.S01-S04", Debrid: "torbox",
		Status: types.TorrentStatusDownloaded, Progress: 100, Added: time.Now().Add(-30 * 24 * time.Hour),
		Files: map[string]types.File{
			"S02E02.mkv": file("S02E02.mkv", "20", 2380319512),
			"S03E04.mkv": file("S03E04.mkv", "32", 2380137255),
			"S01E01.mkv": file("S01E01.mkv", "8", 1597347194),
		},
	}
}

func TestRefreshResyncsPlacementWhenProviderRenumbersFiles(t *testing.T) {
	entry := renumberedEntry()
	m := refreshTestManager(t, entry)
	m.clients.Store("torbox", listingProvider{})
	svc, err := edgecache.New(config.EdgeCache{Enabled: true, Dir: t.TempDir(), HeadSize: "4B", TailSize: "2B"}, nil, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	m.edgeCache = svc
	store := svc.Store()
	for name, f := range entry.Files {
		key := edgecache.Key(entry.InfoHash, name, f.Size)
		if err := store.PutHead(key, f.Size, []byte("head")); err != nil {
			t.Fatal(err)
		}
		if err := store.PutTail(key, f.Size, []byte("tl")); err != nil {
			t.Fatal(err)
		}
	}

	remote := renumberedRemote()
	newTorrents, _, _, err := m.detectTorrentChanges("torbox", map[string]*types.Torrent{entry.InfoHash: remote})
	if err != nil {
		t.Fatal(err)
	}
	if len(newTorrents) != 1 {
		t.Fatalf("renumbered files were not picked up for resync: %d torrents", len(newTorrents))
	}

	synced, err := m.processSyncTorrent(newTorrents[0])
	if err != nil || synced == nil {
		t.Fatalf("processSyncTorrent: %v, %v", synced, err)
	}
	got := synced.Providers["torbox"].Files
	if got["S02E02.mkv"].Id != "20" || got["S03E04.mkv"].Id != "32" || got["S01E01.mkv"].Id != "8" {
		t.Fatalf("placement ids not resynced: %+v %+v %+v", got["S02E02.mkv"], got["S03E04.mkv"], got["S01E01.mkv"])
	}

	// Stored heads/tails of renumbered files may hold the wrong file's bytes
	// and must be refilled; an unchanged file keeps its parts.
	for name, f := range entry.Files {
		key := edgecache.Key(entry.InfoHash, name, f.Size)
		complete := store.Complete(key, f.Size)
		if name == "S01E01.mkv" && !complete {
			t.Errorf("%s: unchanged file lost its edge cache parts", name)
		}
		if name != "S01E01.mkv" && complete {
			t.Errorf("%s: renumbered file kept possibly wrong edge cache parts", name)
		}
	}
}
