package manager

import (
	"path/filepath"
	"strings"
	"unicode"

	"github.com/sirrobot01/decypharr/internal/utils"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// entryNameFromDebrid returns the name an entry should carry after a provider
// update. That name is what the Arr sees (qBittorrent name and content_path)
// and the symlink folder (DownloadPath).
//
// Normally the provider's name wins. But TorBox sometimes reports a cached
// multi-file pack under the name of one of its files (for example
// "Show S02E03 ....mkv" for a season pack). Used as the folder name, Sonarr
// parses it as that one episode, imports it, rejects every other file as
// "unexpected considering the folder name" and drops the download. So when a
// torrent that is not known to be single-file carries a file-like name, keep
// the name the entry already has (the Arr's own release name, without
// Comet's emoji prefix), or else use the torrent's top-level folder.
func entryNameFromDebrid(current string, t *debridTypes.Torrent) string {
	name := t.Name
	if name == "" {
		return current
	}
	if len(t.Files) == 1 || !nameLooksLikeFile(name, t.Files) {
		return name
	}
	if c := utils.CleanReleaseName(current); c != "" && !nameLooksLikeFile(c, t.Files) {
		return c
	}
	if folder := utils.CleanReleaseName(t.OriginalFilename); folder != "" && !nameLooksLikeFile(folder, t.Files) {
		return folder
	}
	return name
}

// nameLooksLikeFile reports whether name is a media file name, or matches one
// of the torrent's files with or without its extension (compared on letters
// and digits only, since TorBox may swap dots for spaces).
func nameLooksLikeFile(name string, files map[string]debridTypes.File) bool {
	if utils.IsMediaFile(name) {
		return true
	}
	key := nameKey(name)
	if key == "" {
		return false
	}
	for fileName, f := range files {
		if nameKey(filepath.Base(fileName)) == key || (f.Name != "" && nameKey(filepath.Base(f.Name)) == key) {
			return true
		}
	}
	return false
}

func nameKey(name string) string {
	name = utils.RemoveExtension(strings.TrimSpace(name))
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}
