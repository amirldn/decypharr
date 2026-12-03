package manager

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func packTorrent(name, folder string, fileNames ...string) *debridTypes.Torrent {
	t := &debridTypes.Torrent{
		Id:               "161980641",
		InfoHash:         strings.Repeat("b6", 20),
		Name:             name,
		OriginalFilename: folder,
		Status:           debridTypes.TorrentStatusDownloaded,
		Debrid:           "torbox",
		Files:            make(map[string]debridTypes.File),
	}
	for i, f := range fileNames {
		t.Files[f] = debridTypes.File{Id: fmt.Sprint(i), Name: f, Size: 1 << 30, Path: folder + "/" + f}
	}
	return t
}

func packRequest(name string) *ImportRequest {
	return &ImportRequest{
		Magnet:         &utils.Magnet{InfoHash: strings.Repeat("b6", 20), Name: name},
		Arr:            arr.Arr{Name: "sonarr"},
		DownloadFolder: "/mnt/symlinks",
	}
}

// TorBox sometimes names a cached season pack after one of its files. The
// Arr-facing name and symlink folder must stay the pack's name, or Sonarr
// parses the folder as that one episode and rejects the rest of the pack.
func TestMultiFilePackNamedAfterOneFileKeepsPackName(t *testing.T) {
	const pack = "Severance (2022) S02 (1080p ATVP WEB-DL H265 SDR DDP Atmos 5.1 English - HONE)"
	files := make([]string, 0, 10)
	for ep := 1; ep <= 10; ep++ {
		files = append(files, fmt.Sprintf("Severance (2022) S02E%02d (1080p ATVP WEB-DL H265 SDR DDP Atmos 5.1 English - HONE).mkv", ep))
	}

	cases := []struct {
		name     string
		request  string // the Arr's release name (Comet prefixes "📄 ")
		provider string // the name TorBox's mylist reports
		folder   string // the torrent's top-level folder
		files    []string
		want     string
	}{
		{
			name:     "file name with extension, keeps request name without Comet prefix",
			request:  "📄 " + pack,
			provider: files[2],
			folder:   pack,
			files:    files,
			want:     pack,
		},
		{
			name:     "file name without extension, folder in another script",
			request:  "📄 The Devil's Plan S01 1080p NF WEB-DL DDP5.1 x264",
			provider: "The.Devil's.Plan.S01E05.1080p.NF.WEB-DL.DDP5.1.x264",
			folder:   "데블스 플랜 (The Devil's Plan 2023)",
			files: []string{
				"The.Devil's.Plan.S01E01.1080p.NF.WEB-DL.DDP5.1.x264.mkv",
				"The.Devil's.Plan.S01E05.1080p.NF.WEB-DL.DDP5.1.x264.mkv",
				"The.Devil's.Plan.S01E12.1080p.NF.WEB-DL.DDP5.1.x264.mkv",
			},
			want: "The Devil's Plan S01 1080p NF WEB-DL DDP5.1 x264",
		},
		{
			name:     "no request name, falls back to the torrent folder",
			request:  "",
			provider: files[2],
			folder:   pack,
			files:    files,
			want:     pack,
		},
		{
			name:     "provider pack name is kept",
			request:  "📄 " + pack,
			provider: pack,
			folder:   pack,
			files:    files,
			want:     pack,
		},
		{
			name:     "single-file torrent keeps the provider name",
			request:  "📄 The.Devils.Plan.S01E03.1080p.WEB.h264-EDITH[eztv.re].mkv",
			provider: "The Devils Plan S01E03 1080p WEB h264-EDITH",
			folder:   "The.Devils.Plan.S01E03.1080p.WEB.h264-EDITH[eztv.re].mkv",
			files:    []string{"The.Devils.Plan.S01E03.1080p.WEB.h264-EDITH[eztv.re].mkv"},
			want:     "The Devils Plan S01E03 1080p WEB h264-EDITH",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entry := newTorrentQueueEntry(packRequest(tc.request), debridTypes.TorrentStatusQueued)
			// The submit reply carries the request's name and no files yet.
			applyDebridTorrentToEntry(entry, &debridTypes.Torrent{Name: tc.request, Debrid: "torbox", Files: map[string]debridTypes.File{}})
			// Then mylist reports the provider's name and the files.
			applyDebridTorrentToEntry(entry, packTorrent(tc.provider, tc.folder, tc.files...))

			if entry.Name != tc.want {
				t.Fatalf("entry.Name = %q, want %q", entry.Name, tc.want)
			}
			if got, want := entry.DownloadPath(), filepath.Join("/mnt/symlinks/sonarr", tc.want); got != want {
				t.Fatalf("DownloadPath() = %q, want %q", got, want)
			}
			if entry.OriginalFilename != tc.folder {
				t.Fatalf("OriginalFilename = %q, want the mount folder %q", entry.OriginalFilename, tc.folder)
			}
		})
	}
}

// Comet's "📄 " prefix must not reach the content path the Arr is shown
// while the download is still queued.
func TestQueueEntryDropsCometPrefix(t *testing.T) {
	entry := newTorrentQueueEntry(packRequest("📄 Some.Show.S01.1080p.WEB-DL-GRP"), debridTypes.TorrentStatusQueued)
	if entry.Name != "Some.Show.S01.1080p.WEB-DL-GRP" {
		t.Fatalf("entry.Name = %q", entry.Name)
	}
	if want := filepath.Join("/mnt/symlinks/sonarr", "Some.Show.S01.1080p.WEB-DL-GRP"); entry.ContentPath != want {
		t.Fatalf("ContentPath = %q, want %q", entry.ContentPath, want)
	}
}

func TestCleanReleaseName(t *testing.T) {
	for in, want := range map[string]string{
		"📄 Severance (2022) S02":         "Severance (2022) S02",
		"📦 Show S01":                     "Show S01",
		"⚡️ Show S01":                    "Show S01", // emoji + variation selector
		"[SubsPlease] Bleach - 01":       "[SubsPlease] Bleach - 01",
		"  Plain.Name.2020  ":            "Plain.Name.2020",
		"데블스 플랜 (The Devil's Plan 2023)": "데블스 플랜 (The Devil's Plan 2023)",
		"📄": "",
	} {
		if got := utils.CleanReleaseName(in); got != want {
			t.Errorf("CleanReleaseName(%q) = %q, want %q", in, got, want)
		}
	}
}
