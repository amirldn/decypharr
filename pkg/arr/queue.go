package arr

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

type QueueAction string

// queueCleanupGrace is how long an import problem must persist before the
// cleanup acts on it.
const queueCleanupGrace = 15 * time.Minute

const (
	QueueActionNone              QueueAction = ""
	QueueActionImport            QueueAction = "import"
	QueueActionBlocklist         QueueAction = "blacklist"
	QueueActionBlocklistResearch QueueAction = "blacklist_research"
)

type QueueResponseScheme struct {
	Page          int           `json:"page"`
	PageSize      int           `json:"pageSize"`
	SortKey       string        `json:"sortKey"`
	SortDirection string        `json:"sortDirection"`
	TotalRecords  int           `json:"totalRecords"`
	Records       []QueueSchema `json:"records"`
}

type QueueSchema struct {
	SeriesId              int    `json:"seriesId"`
	EpisodeId             int    `json:"episodeId"`
	SeasonNumber          int    `json:"seasonNumber"`
	Title                 string `json:"title"`
	Status                string `json:"status"`
	TrackedDownloadStatus string `json:"trackedDownloadStatus"`
	TrackedDownloadState  string `json:"trackedDownloadState"`
	StatusMessages        []struct {
		Title    string   `json:"title"`
		Messages []string `json:"messages"`
	} `json:"statusMessages"`
	DownloadId                          string `json:"downloadId"`
	Protocol                            string `json:"protocol"`
	DownloadClient                      string `json:"downloadClient"`
	DownloadClientHasPostImportCategory bool   `json:"downloadClientHasPostImportCategory"`
	Indexer                             string `json:"indexer"`
	OutputPath                          string `json:"outputPath"`
	EpisodeHasFile                      bool   `json:"episodeHasFile"`
	Id                                  int    `json:"id"`
}

// catalogMatchers are the predicates for the built-in cleanup rules, keyed by
// config.QueueCleanupRule.ID. text is the lowercased join of a queue item's
// status message titles and messages.
var catalogMatchers = map[string]func(item QueueSchema, text string) bool{
	"failed_download": func(item QueueSchema, _ string) bool {
		return strings.EqualFold(item.Status, "failed")
	},
	"title_mismatch": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "title mismatch")
	},
	"matched_by_id": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "matched to") && strings.Contains(text, "by id")
	},
	"unable_to_parse": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "unable to parse download")
	},
	"no_eligible_files": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "no files found are eligible")
	},
	"episodes_missing": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "not imported or missing from the release")
	},
	"file_empty": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "file is empty")
	},
	"invalid_local_path": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "is not a valid local path")
	},
	"not_grabbed": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "not in a category")
	},
}

func (s *Service) Queue(ctx context.Context, name string) ([]QueueSchema, error) {
	instance, err := s.instance(name)
	if err != nil {
		return nil, err
	}

	items := make([]QueueSchema, 0)
	for page := 1; ; page++ {
		query := url.Values{"page": {strconv.Itoa(page)}, "pageSize": {"200"}}
		var response QueueResponseScheme
		resp, err := s.get(ctx, instance, "api/v3/queue?"+query.Encode(), &response)
		if err != nil {
			return items, err
		}
		if err := expectStatus(resp, http.StatusOK); err != nil {
			return items, err
		}

		items = append(items, response.Records...)
		if len(response.Records) == 0 || len(items) >= response.TotalRecords {
			return items, nil
		}
	}
}

// CleanupQueue applies the configured cleanup rules to one instance's queue.
func (s *Service) CleanupQueue(ctx context.Context, name string) error {
	items, err := s.Queue(ctx, name)
	if err != nil {
		return err
	}

	rules := config.Get().QueueCleanup.Rules
	now := s.clock()
	pending := make(map[string]struct{})
	// Removals are grouped by action and by whether the download stays in the
	// client: a partly imported pack keeps its files, because the episodes
	// already imported link to them.
	type removal struct {
		skipRedownload, removeFromClient bool
	}
	removals := make(map[removal][]int)
	var manualImports []string
	for _, item := range items {
		action := resolveQueueAction(item, rules)
		if (action == QueueActionBlocklist || action == QueueActionBlocklistResearch) &&
			!s.importProblemPersisted(name, item, now, pending) {
			continue
		}
		switch action {
		case QueueActionBlocklist, QueueActionBlocklistResearch:
			key := removal{
				skipRedownload:   action == QueueActionBlocklist,
				removeFromClient: !catalogMatchers["episodes_missing"](item, queueStatusText(item)),
			}
			removals[key] = append(removals[key], item.Id)
		case QueueActionImport:
			// Sonarr lists a season pack once per episode, all sharing one downloadId.
			if !slices.Contains(manualImports, item.DownloadId) {
				manualImports = append(manualImports, item.DownloadId)
			}
		}
	}
	s.forgetClearedImportProblems(name, pending)

	for key, ids := range removals {
		if err := s.removeQueueItems(ctx, name, ids, key.skipRedownload, key.removeFromClient); err != nil {
			msg := "Queue cleanup: blocklist and research failed"
			if key.skipRedownload {
				msg = "Queue cleanup: blocklist failed"
			}
			s.logger.Error().Err(err).Str("arr", name).Bool("remove_from_client", key.removeFromClient).Msg(msg)
		}
	}
	s.forgetLeftImportBackoffs(name, manualImports)
	for _, downloadID := range manualImports {
		if s.importBackedOff(name, downloadID, now) {
			continue
		}
		err := s.ManualImport(ctx, name, downloadID)
		switch {
		case err == nil:
		case errors.Is(err, ErrNothingToImport), errors.Is(err, ErrIncompleteCandidate):
			// Retrying every pass changes nothing and costs the Arr a full
			// manual import scan of the download each time.
			s.backOffImport(name, downloadID, now)
			s.logger.Info().Err(err).Str("arr", name).Str("download_id", downloadID).
				Dur("retry_in", importBackoff).Msg("Queue cleanup: nothing importable, backing off")
		default:
			s.logger.Error().Err(err).Str("arr", name).Msg("Queue cleanup: manual import failed")
		}
	}
	return nil
}

// importBackoff is how long queue cleanup leaves a download alone after a
// manual import found nothing it could submit.
const importBackoff = 6 * time.Hour

func (s *Service) importBackedOff(name, downloadID string, now time.Time) bool {
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	until, ok := s.importBackoff[name][downloadID]
	return ok && now.Before(until)
}

func (s *Service) backOffImport(name, downloadID string, now time.Time) {
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	if s.importBackoff == nil {
		s.importBackoff = make(map[string]map[string]time.Time)
	}
	if s.importBackoff[name] == nil {
		s.importBackoff[name] = make(map[string]time.Time)
	}
	s.importBackoff[name][downloadID] = now.Add(importBackoff)
}

// forgetLeftImportBackoffs drops backoffs for downloads that are no longer
// queued for a manual import, so a re-grab with the same downloadId is tried
// straight away.
func (s *Service) forgetLeftImportBackoffs(name string, queued []string) {
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	for downloadID := range s.importBackoff[name] {
		if !slices.Contains(queued, downloadID) {
			delete(s.importBackoff[name], downloadID)
		}
	}
}

// resolveQueueAction picks what to do with one queue item. Only failed items
// and those flagged warning or error are considered, and the first matching
// rule wins.
func resolveQueueAction(item QueueSchema, rules []config.QueueCleanupRule) QueueAction {
	status := strings.ToLower(item.TrackedDownloadStatus)
	if !strings.EqualFold(item.Status, "failed") && status != "warning" && status != "error" {
		return QueueActionNone
	}

	text := queueStatusText(item)

	for _, rule := range rules {
		matched := false
		if rule.ID != "" {
			if match, ok := catalogMatchers[rule.ID]; ok {
				matched = match(item, text)
			}
		} else if needle := strings.ToLower(strings.TrimSpace(rule.Match)); needle != "" {
			matched = strings.Contains(text, needle)
		}
		if !matched {
			continue
		}
		switch QueueAction(rule.Action) {
		case QueueActionImport, QueueActionBlocklist, QueueActionBlocklistResearch:
			return QueueAction(rule.Action)
		default:
			return QueueActionNone
		}
	}
	return QueueActionNone
}

// queueStatusText is the lowercased join of a queue item's status message
// titles and messages, which the cleanup rules match against.
func queueStatusText(item QueueSchema) string {
	var builder strings.Builder
	for _, message := range item.StatusMessages {
		builder.WriteString(message.Title)
		builder.WriteByte(' ')
		builder.WriteString(strings.Join(message.Messages, " "))
		builder.WriteByte(' ')
	}
	return strings.ToLower(builder.String())
}

// removeQueueItems blocklists and removes queue items. skipRedownload keeps the
// Arr from searching for a replacement; removeFromClient also deletes the
// download from decypharr.
func (s *Service) removeQueueItems(ctx context.Context, name string, ids []int, skipRedownload, removeFromClient bool) error {
	instance, err := s.instance(name)
	if err != nil {
		return err
	}
	query := url.Values{
		"removeFromClient": {strconv.FormatBool(removeFromClient)},
		"blocklist":        {"true"},
		"skipRedownload":   {strconv.FormatBool(skipRedownload)},
		"changeCategory":   {"false"},
	}
	payload := struct {
		Ids []int `json:"ids"`
	}{Ids: ids}

	resp, err := s.mutate(ctx, instance, http.MethodDelete, "api/v3/queue/bulk?"+query.Encode(), payload, nil)
	if err != nil {
		return fmt.Errorf("remove queue items: %w", err)
	}
	if err := expectSuccess(resp); err != nil {
		return fmt.Errorf("remove queue items: %w", err)
	}
	return nil
}

// importProblemPersisted reports whether a queue item may be blocklisted now.
// A download the client reports as failed is acted on at once. Anything else
// (an import problem) must stay in a failing state for queueCleanupGrace:
// Sonarr and Radarr retry imports about once a minute, so a short read
// failure on the mount resolves itself, while a blocklist is permanent. Items
// still inside the grace period are recorded in pending.
func (s *Service) importProblemPersisted(name string, item QueueSchema, now time.Time, pending map[string]struct{}) bool {
	if strings.EqualFold(item.Status, "failed") {
		return true
	}
	key := item.DownloadId
	if key == "" {
		key = strconv.Itoa(item.Id)
	}

	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	if s.cleanupSeen == nil {
		s.cleanupSeen = make(map[string]map[string]time.Time)
	}
	seen := s.cleanupSeen[name]
	if seen == nil {
		seen = make(map[string]time.Time)
		s.cleanupSeen[name] = seen
	}
	first, ok := seen[key]
	if !ok {
		first = now
		seen[key] = now
		s.logger.Debug().Str("arr", name).Str("download_id", key).Str("title", item.Title).
			Dur("grace", queueCleanupGrace).Msg("Queue cleanup: import problem seen; waiting before acting")
	}
	pending[key] = struct{}{}
	return now.Sub(first) >= queueCleanupGrace
}

// forgetClearedImportProblems drops grace timers for downloads that no longer
// show an import problem, so a later, unrelated failure starts a fresh timer.
func (s *Service) forgetClearedImportProblems(name string, pending map[string]struct{}) {
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	for key := range s.cleanupSeen[name] {
		if _, ok := pending[key]; !ok {
			delete(s.cleanupSeen[name], key)
		}
	}
}

func (s *Service) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}
