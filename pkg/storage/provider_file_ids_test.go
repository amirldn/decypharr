package storage

import (
	"testing"

	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// Between 22 and 26 Nov 2026 TorBox renumbered the files of 11 cached
// torrents (same torrent id, same status; updated_at moved). decypharr kept
// the old file ids, so requestdl for "Korra S02E02" (stored id 32) returned
// TorBox's current file 32, S03E04. Reads past the wrong file's end got
// HTTP 416 and smaller-or-equal mismatches served the wrong episode.
func TestNeedsUpdateDetectsRenumberedProviderFileIDs(t *testing.T) {
	placement := &ProviderEntry{
		ID:     "115713421",
		Status: debridTypes.TorrentStatusDownloaded,
		Files: map[string]*ProviderFile{
			"S02E02.mkv": {Id: "32", Link: "torbox://115713421/32"},
			"S03E04.mkv": {Id: "48", Link: "torbox://115713421/48"},
		},
	}
	remote := func(ids map[string]string) *debridTypes.Torrent {
		files := map[string]debridTypes.File{}
		for name, id := range ids {
			files[name] = debridTypes.File{Name: name, Id: id}
		}
		return &debridTypes.Torrent{Id: "115713421", Status: debridTypes.TorrentStatusDownloaded, Files: files}
	}

	if placement.NeedsUpdate(remote(map[string]string{"S02E02.mkv": "32", "S03E04.mkv": "48"})) {
		t.Fatal("unchanged file ids must not force an update")
	}
	if !placement.NeedsUpdate(remote(map[string]string{"S02E02.mkv": "20", "S03E04.mkv": "32"})) {
		t.Fatal("renumbered file ids must force an update")
	}
	// Providers whose torrent list carries no files (Real-Debrid) or no file
	// ids (AllDebrid) must not churn every refresh.
	if placement.NeedsUpdate(&debridTypes.Torrent{Id: "115713421", Status: debridTypes.TorrentStatusDownloaded}) {
		t.Fatal("a listing without files must not force an update")
	}
	if placement.NeedsUpdate(remote(map[string]string{"S02E02.mkv": "", "S03E04.mkv": ""})) {
		t.Fatal("a listing without file ids must not force an update")
	}
	if placement.NeedsUpdate(remote(map[string]string{"other.nfo": "0"})) {
		t.Fatal("files unknown to the placement must not force an update")
	}
}

func TestChangedFileIDs(t *testing.T) {
	old := &ProviderEntry{Files: map[string]*ProviderFile{
		"a.mkv": {Id: "1"}, "b.mkv": {Id: "2"}, "c.mkv": {Id: "3"}, "d.mkv": {Id: ""},
	}}
	cur := &ProviderEntry{Files: map[string]*ProviderFile{
		"a.mkv": {Id: "1"}, "b.mkv": {Id: "3"}, "c.mkv": {Id: "2"}, "d.mkv": {Id: "9"}, "e.mkv": {Id: "4"},
	}}
	got := ChangedFileIDs(old, cur)
	if len(got) != 2 || !contains(got, "b.mkv") || !contains(got, "c.mkv") {
		t.Fatalf("ChangedFileIDs = %v, want [b.mkv c.mkv]", got)
	}
	if ChangedFileIDs(nil, cur) != nil || ChangedFileIDs(old, nil) != nil {
		t.Fatal("nil placements have no changed ids")
	}
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
