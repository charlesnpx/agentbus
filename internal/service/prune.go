//go:build darwin || linux

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/charlesnpx/agentbus/engine"
	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
	"golang.org/x/sys/unix"
)

const (
	defaultSuccessfulPruneAge = 7 * 24 * time.Hour
	defaultFailedPruneAge     = 30 * 24 * time.Hour
	autoPruneMaxJobsPerSweep  = 64
	maxPruneDetails           = 128
)

func (s *Server) handleArtifactsPrune(raw json.RawMessage) requestOutcome {
	var params protocol.ArtifactsPruneParams
	if err := decodeStrict(raw, &params); err != nil {
		return invalidParams(err)
	}
	successfulAge, err := parsePruneAge(params.SuccessfulOlderThan, defaultSuccessfulPruneAge)
	if err != nil {
		return invalidParams(fmt.Errorf("successfulOlderThan: %w", err))
	}
	failedAge, err := parsePruneAge(params.FailedOlderThan, defaultFailedPruneAge)
	if err != nil {
		return invalidParams(fmt.Errorf("failedOlderThan: %w", err))
	}
	dryRun := true
	if params.DryRun != nil {
		dryRun = *params.DryRun
	}
	store, err := s.ensureJobStore()
	if err != nil {
		return jobStoreUnavailable("open job store", err)
	}
	result, err := s.pruneArtifacts(store, dryRun, successfulAge, failedAge)
	if err != nil {
		return jobStoreUnavailable("prune artifacts", err)
	}
	return requestOutcome{result: result}
}

func parsePruneAge(value string, fallback time.Duration) (time.Duration, error) {
	if value == "" {
		return fallback, nil
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, errors.New("must be a duration such as 168h")
	}
	age, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("must be a duration such as 168h: %w", err)
	}
	if age <= 0 {
		return 0, errors.New("must be greater than zero")
	}
	return age, nil
}

func (s *Server) automaticPruneLoop(ctx context.Context) {
	if s == nil || s.pruneInterval <= 0 {
		return
	}
	if store, err := s.ensureJobStore(); err != nil {
		logPruneError(err)
	} else if _, err := s.automaticPrunePass(ctx, store); err != nil && ctx.Err() == nil {
		logPruneError(err)
	}
	ticker := time.NewTicker(s.pruneInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			store, err := s.ensureJobStore()
			if err != nil {
				logPruneError(err)
				continue
			}
			if _, err := s.automaticPrunePass(ctx, store); err != nil && ctx.Err() == nil {
				logPruneError(err)
			}
		}
	}
}

func logPruneError(err error) {
	if err != nil {
		log.Printf("agentbus daemon: artifact retention sweep: %v", err)
	}
}

func (s *Server) pruneArtifacts(store *jobstore.Store, dryRun bool, successfulAge, failedAge time.Duration) (protocol.ArtifactsPruneResult, error) {
	if s == nil || store == nil {
		return protocol.ArtifactsPruneResult{}, errors.New("prune service or job store is unavailable")
	}
	s.pruneMu.Lock()
	defer s.pruneMu.Unlock()

	root, err := filepath.Abs(s.stateRoot)
	if err != nil {
		return protocol.ArtifactsPruneResult{}, fmt.Errorf("resolve state root: %w", err)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return protocol.ArtifactsPruneResult{}, fmt.Errorf("evaluate state root: %w", err)
	}
	records, err := store.List()
	if err != nil {
		return protocol.ArtifactsPruneResult{}, err
	}
	protected, err := s.protectedCodexHomesIfPresent(store, root)
	if err != nil {
		return protocol.ArtifactsPruneResult{}, err
	}
	result, err := s.pruneArtifactRecordsWithProtected(store, root, records, protected, dryRun, successfulAge, failedAge)
	if err != nil {
		return result, err
	}
	s.pruneOrphanCodexHomes(store, root, protected, dryRun, failedAge, &result)
	return result, nil
}

func (s *Server) automaticPruneSweep(store *jobstore.Store) (protocol.ArtifactsPruneResult, error) {
	return s.automaticPrunePass(context.Background(), store)
}

func (s *Server) automaticPrunePass(ctx context.Context, store *jobstore.Store) (protocol.ArtifactsPruneResult, error) {
	if s == nil || store == nil {
		return protocol.ArtifactsPruneResult{}, errors.New("prune service or job store is unavailable")
	}
	s.pruneMu.Lock()
	defer s.pruneMu.Unlock()
	root, err := filepath.Abs(s.stateRoot)
	if err != nil {
		return protocol.ArtifactsPruneResult{}, fmt.Errorf("resolve state root: %w", err)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return protocol.ArtifactsPruneResult{}, fmt.Errorf("evaluate state root: %w", err)
	}
	protected, err := s.protectedCodexHomesIfPresent(store, root)
	if err != nil {
		return protocol.ArtifactsPruneResult{}, err
	}
	result := emptyPruneResult(false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
	after := ""
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		records, next, more, err := store.ListPage(autoPruneMaxJobsPerSweep, after)
		if err != nil {
			return result, err
		}
		page, err := s.pruneArtifactRecordsWithProtected(store, root, records, protected, false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
		if err != nil {
			return result, err
		}
		mergePruneDetails(&result, page)
		result.RemovedBytes += page.RemovedBytes
		if !more {
			s.pruneOrphanCodexHomes(store, root, protected, false, defaultFailedPruneAge, &result)
			return result, nil
		}
		after = next
	}
}

func (s *Server) pruneArtifactRecords(store *jobstore.Store, root string, records []jobstore.Record, dryRun bool, successfulAge, failedAge time.Duration) (protocol.ArtifactsPruneResult, error) {
	protected, err := s.protectedCodexHomesIfPresent(store, root)
	if err != nil {
		return protocol.ArtifactsPruneResult{}, err
	}
	return s.pruneArtifactRecordsWithProtected(store, root, records, protected, dryRun, successfulAge, failedAge)
}

func (s *Server) pruneArtifactRecordsWithProtected(store *jobstore.Store, root string, records []jobstore.Record, protectedCodexHomes map[string]bool, dryRun bool, successfulAge, failedAge time.Duration) (protocol.ArtifactsPruneResult, error) {
	result := emptyPruneResult(dryRun, successfulAge, failedAge)
	logsFD, logsErr := openExistingManagedDirectory(root, "artifacts", "logs")
	if logsErr == nil {
		defer unix.Close(logsFD)
	} else {
		logsFD = -1
	}
	resultsFD, resultsErr := openExistingManagedDirectory(root, "artifacts", "results")
	if resultsErr == nil {
		defer unix.Close(resultsFD)
	} else {
		resultsFD = -1
	}
	codexFD, codexErr := openExistingManagedDirectory(root, "sessions", "codex")
	if codexErr == nil {
		defer unix.Close(codexFD)
	} else {
		codexFD = -1
	}
	resultAge := failedAge
	if successfulAge > resultAge {
		resultAge = successfulAge
	}
	now := time.Now().UTC()
	for _, record := range records {
		if s.activeExecution(record.JobID) != nil {
			addPruneSkip(&result, protocol.PruneSkip{JobID: record.JobID, Reason: "job still has an active execution"})
			continue
		}
		if !record.State.IsTerminal() {
			addPruneSkip(&result, protocol.PruneSkip{JobID: record.JobID, Reason: "job is active or queued"})
			continue
		}
		if record.FinishedAt == nil {
			addPruneSkip(&result, protocol.PruneSkip{JobID: record.JobID, Reason: "terminal job has no finish time"})
			continue
		}

		threshold := failedAge
		if record.State == protocol.PublicStateCompleted {
			threshold = successfulAge
		}
		pastRetentionThreshold := !now.Before(record.FinishedAt.Add(threshold))

		if !protectedCodexHomes[record.JobID] {
			if codexFD >= 0 {
				if pastRetentionThreshold && codexHomeEligibleForRemoval(record) {
					s.pruneCodexSessionDir(root, codexFD, record.JobID, dryRun, &result)
				} else {
					s.pruneCodexHomeCache(root, codexFD, record.JobID, dryRun, &result)
				}
			} else if codexErr != nil && !errors.Is(codexErr, unix.ENOENT) && record.Backend == "codex" {
				addPruneSkip(&result, protocol.PruneSkip{
					JobID:  record.JobID,
					Path:   filepath.Join(root, "sessions", "codex"),
					Reason: "open owned Codex sessions directory: " + codexErr.Error(),
				})
			}
		}

		if !pastRetentionThreshold {
			addPruneSkip(&result, protocol.PruneSkip{
				JobID:  record.JobID,
				Reason: fmt.Sprintf("job is younger than the %s retention threshold", threshold),
			})
			continue
		}

		if logsFD >= 0 {
			s.pruneJobLogs(store, root, logsFD, record, dryRun, &result)
		} else if errors.Is(logsErr, unix.ENOENT) && !dryRun && !record.LogsPruned {
			if _, err := store.MarkLogsPruned(record.JobID); err != nil {
				addPruneSkip(&result, protocol.PruneSkip{JobID: record.JobID, Reason: "record pruned logs: " + err.Error()})
			}
		} else if logsErr != nil && !errors.Is(logsErr, unix.ENOENT) {
			addPruneSkip(&result, protocol.PruneSkip{
				JobID:  record.JobID,
				Path:   filepath.Join(root, "artifacts", "logs"),
				Reason: "open owned log directory: " + logsErr.Error(),
			})
		}

		if !now.Before(record.FinishedAt.Add(resultAge)) {
			if resultsFD >= 0 {
				s.pruneJobResult(root, resultsFD, record, dryRun, &result)
			} else if resultsErr != nil && !errors.Is(resultsErr, unix.ENOENT) {
				addPruneSkip(&result, protocol.PruneSkip{
					JobID:  record.JobID,
					Path:   filepath.Join(root, "artifacts", "results"),
					Reason: "open owned result directory: " + resultsErr.Error(),
				})
			}
		}
	}
	return result, nil
}

// The pass visits every record, but its response must fit in a bounded RPC
// frame. Counts and byte totals still describe the complete pass.
func addPruneItem(result *protocol.ArtifactsPruneResult, item protocol.PruneItem, dryRun bool) {
	item.Path = boundProviderValue(item.Path, 1024)
	if dryRun {
		result.WouldRemoveCount++
		if len(result.WouldRemove) < maxPruneDetails {
			result.WouldRemove = append(result.WouldRemove, item)
		} else {
			result.DetailsTruncated = true
		}
		return
	}
	result.RemovedCount++
	if len(result.Removed) < maxPruneDetails {
		result.Removed = append(result.Removed, item)
	} else {
		result.DetailsTruncated = true
	}
}

func addPruneSkip(result *protocol.ArtifactsPruneResult, skip protocol.PruneSkip) {
	result.SkippedCount++
	if len(result.Skipped) >= maxPruneDetails {
		result.DetailsTruncated = true
		return
	}
	skip.Path = boundProviderValue(skip.Path, 1024)
	skip.Reason = boundProviderValue(skip.Reason, 512)
	result.Skipped = append(result.Skipped, skip)
}

func mergePruneDetails(result *protocol.ArtifactsPruneResult, page protocol.ArtifactsPruneResult) {
	for _, item := range page.Removed {
		if len(result.Removed) < maxPruneDetails {
			result.Removed = append(result.Removed, item)
		}
	}
	for _, skip := range page.Skipped {
		if len(result.Skipped) < maxPruneDetails {
			result.Skipped = append(result.Skipped, skip)
		}
	}
	result.RemovedCount += page.RemovedCount
	result.SkippedCount += page.SkippedCount
	result.DetailsTruncated = result.DetailsTruncated || page.DetailsTruncated || result.RemovedCount > len(result.Removed) || result.SkippedCount > len(result.Skipped)
}

func emptyPruneResult(dryRun bool, successfulAge, failedAge time.Duration) protocol.ArtifactsPruneResult {
	return protocol.ArtifactsPruneResult{
		DryRun:              dryRun,
		SuccessfulOlderThan: successfulAge.String(),
		FailedOlderThan:     failedAge.String(),
		WouldRemove:         make([]protocol.PruneItem, 0),
		Removed:             make([]protocol.PruneItem, 0),
		Skipped:             make([]protocol.PruneSkip, 0),
	}
}

func (s *Server) pruneJobLogs(store *jobstore.Store, root string, logsFD int, record jobstore.Record, dryRun bool, result *protocol.ArtifactsPruneResult) {
	base, err := engine.LogPathsForLayout(engine.WorkspaceLayout{Logs: filepath.Join(root, "artifacts", "logs")}, record.JobID)
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Reason: "invalid job log identity: " + err.Error()})
		return
	}
	itemPath, err := itemSidecarPath(base.Stdout)
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Reason: "resolve transcript sidecar: " + err.Error()})
		return
	}
	paths := []struct {
		kind string
		path string
		name string
	}{
		{kind: "transcript", path: itemPath, name: filepath.Base(itemPath)},
		{kind: "log", path: base.Stdout, name: filepath.Base(base.Stdout)},
		{kind: "log", path: base.Stderr, name: filepath.Base(base.Stderr)},
	}
	type presentSidecar struct {
		kind string
		path string
		name string
	}
	presentSidecars := make([]presentSidecar, 0, len(paths))
	for _, candidate := range paths {
		size, filePresent, statErr := managedRegularFileSize(logsFD, candidate.name)
		if errors.Is(statErr, unix.ENOENT) || (!filePresent && statErr == nil) {
			continue
		}
		if statErr != nil {
			addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Path: candidate.path, Reason: statErr.Error()})
			continue
		}
		item := protocol.PruneItem{JobID: record.JobID, Kind: candidate.kind, Path: candidate.path, Bytes: size}
		if dryRun {
			addPruneItem(result, item, true)
			result.WouldRemoveBytes += size
			continue
		}
		presentSidecars = append(presentSidecars, presentSidecar{kind: candidate.kind, path: candidate.path, name: candidate.name})
	}
	if dryRun {
		return
	}
	if !record.LogsPruned {
		if _, err := store.MarkLogsPruned(record.JobID); err != nil {
			addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Reason: "record pruned logs: " + err.Error()})
			return
		}
	}
	for _, sidecar := range presentSidecars {
		removedBytes, removeErr := removeManagedRegularFile(logsFD, sidecar.name)
		if errors.Is(removeErr, unix.ENOENT) {
			continue
		}
		if removeErr != nil {
			addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Path: sidecar.path, Reason: removeErr.Error()})
			continue
		}
		item := protocol.PruneItem{JobID: record.JobID, Kind: sidecar.kind, Path: sidecar.path, Bytes: removedBytes}
		addPruneItem(result, item, false)
		result.RemovedBytes += removedBytes
	}
}

func (s *Server) pruneJobResult(root string, resultsFD int, record jobstore.Record, dryRun bool, result *protocol.ArtifactsPruneResult) {
	resultPath, err := engine.ResultPathForLayout(engine.WorkspaceLayout{Results: filepath.Join(root, "artifacts", "results")}, record.JobID)
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Reason: "invalid job result identity: " + err.Error()})
		return
	}
	name := filepath.Base(resultPath)
	size, filePresent, statErr := managedRegularFileSize(resultsFD, name)
	if errors.Is(statErr, unix.ENOENT) || (!filePresent && statErr == nil) {
		return
	}
	if statErr != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Path: resultPath, Reason: statErr.Error()})
		return
	}
	if dryRun {
		addPruneItem(result, protocol.PruneItem{JobID: record.JobID, Kind: "result", Path: resultPath, Bytes: size}, true)
		result.WouldRemoveBytes += size
		return
	}
	removedBytes, removeErr := removeManagedRegularFile(resultsFD, name)
	if errors.Is(removeErr, unix.ENOENT) {
		return
	}
	if removeErr != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: record.JobID, Path: resultPath, Reason: removeErr.Error()})
		return
	}
	addPruneItem(result, protocol.PruneItem{JobID: record.JobID, Kind: "result", Path: resultPath, Bytes: removedBytes}, false)
	result.RemovedBytes += removedBytes
}

func codexHomeEligibleForRemoval(record jobstore.Record) bool {
	if record.Cleanup != protocol.CleanupClean {
		return false
	}
	if record.SessionDiscardedAt != nil {
		return true
	}
	return !record.SessionHomeRetained() || strings.TrimSpace(record.BackendSessionID) == ""
}

func (s *Server) protectedCodexHomesIfPresent(store *jobstore.Store, root string) (map[string]bool, error) {
	codexFD, err := openExistingManagedDirectory(root, "sessions", "codex")
	if err != nil {
		return nil, nil
	}
	_ = unix.Close(codexFD)
	return s.protectedCodexHomes(store)
}

func (s *Server) protectedCodexHomes(store *jobstore.Store) (map[string]bool, error) {
	records, active, err := s.lineageSnapshot(store)
	if err != nil {
		return nil, err
	}
	protected := make(map[string]bool)
	for id := range active {
		protected[id] = true
	}
	s.codexHomesMu.Lock()
	for id := range s.managedCodexHomes {
		protected[id] = true
	}
	s.codexHomesMu.Unlock()

	for _, record := range records {
		if !record.State.IsTerminal() || record.Starting || active[record.JobID] || record.Cleanup != protocol.CleanupClean {
			protected[record.JobID] = true
			seen := map[string]bool{record.JobID: true}
			current := record
			for {
				spec, err := taskSpecFromRecord(current)
				if err != nil || spec.ResumeJobID == "" {
					break
				}
				if seen[spec.ResumeJobID] {
					break
				}
				seen[spec.ResumeJobID] = true
				protected[spec.ResumeJobID] = true
				parent, ok := records[spec.ResumeJobID]
				if !ok {
					break
				}
				current = parent
			}
		}
	}
	return protected, nil
}

func (s *Server) pruneCodexHomeCache(root string, codexFD int, jobID string, dryRun bool, result *protocol.ArtifactsPruneResult) {
	if jobID == "" || filepath.Base(jobID) != jobID || jobID == "." || jobID == ".." {
		return
	}
	homePath := filepath.Join(root, "sessions", "codex", jobID)
	homeFD, err := openManagedDirectoryAt(codexFD, jobID)
	if errors.Is(err, unix.ENOENT) {
		return
	}
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: homePath, Reason: err.Error()})
		return
	}
	defer unix.Close(homeFD)

	for _, name := range codexTransientBloatEntries {
		entryPath := filepath.Join(homePath, name)
		if dryRun {
			size, present, statErr := managedTransientEntryBytes(homeFD, name)
			if statErr != nil {
				addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: entryPath, Reason: statErr.Error()})
				continue
			}
			if !present {
				continue
			}
			addPruneItem(result, protocol.PruneItem{JobID: jobID, Kind: "codex_cache", Path: entryPath, Bytes: size}, true)
			result.WouldRemoveBytes += size
			continue
		}
		removedBytes, removeErr := removeManagedTransientEntry(homeFD, name)
		if errors.Is(removeErr, unix.ENOENT) {
			continue
		}
		if removeErr != nil {
			addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: entryPath, Reason: removeErr.Error()})
			continue
		}
		addPruneItem(result, protocol.PruneItem{JobID: jobID, Kind: "codex_cache", Path: entryPath, Bytes: removedBytes}, false)
		result.RemovedBytes += removedBytes
	}
}

func (s *Server) pruneCodexSessionDir(root string, codexFD int, jobID string, dryRun bool, result *protocol.ArtifactsPruneResult) {
	if jobID == "" || filepath.Base(jobID) != jobID || jobID == "." || jobID == ".." {
		return
	}
	homePath := filepath.Join(root, "sessions", "codex", jobID)
	homeFD, err := openManagedDirectoryAt(codexFD, jobID)
	if errors.Is(err, unix.ENOENT) {
		return
	}
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: homePath, Reason: err.Error()})
		return
	}
	pruneOpenedCodexSessionDir(codexFD, jobID, homePath, homeFD, dryRun, result)
}

func pruneOpenedCodexSessionDir(codexFD int, jobID, homePath string, homeFD int, dryRun bool, result *protocol.ArtifactsPruneResult) {
	var stat unix.Stat_t
	if err := unix.Fstat(homeFD, &stat); err != nil {
		_ = unix.Close(homeFD)
		addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: homePath, Reason: err.Error()})
		return
	}
	size, sizeErr := managedDirectoryBytes(homeFD)
	if sizeErr != nil {
		_ = unix.Close(homeFD)
		addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: homePath, Reason: sizeErr.Error()})
		return
	}
	item := protocol.PruneItem{JobID: jobID, Kind: "codex_session", Path: homePath, Bytes: size}
	if dryRun {
		_ = unix.Close(homeFD)
		addPruneItem(result, item, true)
		result.WouldRemoveBytes += size
		return
	}
	parentFD, err := unix.Dup(codexFD)
	if err != nil {
		_ = unix.Close(homeFD)
		addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: homePath, Reason: err.Error()})
		return
	}
	home := &managedCodexHome{
		path:        homePath,
		name:        jobID,
		parentFD:    parentFD,
		directoryFD: homeFD,
		dev:         uint64(stat.Dev),
		ino:         uint64(stat.Ino),
	}
	removeErr := removeManagedCodexHome(home)
	home.close()
	if removeErr != nil {
		if errors.Is(removeErr, unix.ENOENT) {
			return
		}
		addPruneSkip(result, protocol.PruneSkip{JobID: jobID, Path: homePath, Reason: removeErr.Error()})
		return
	}
	addPruneItem(result, item, false)
	result.RemovedBytes += size
}

func (s *Server) pruneOrphanCodexHomes(store *jobstore.Store, root string, protectedCodexHomes map[string]bool, dryRun bool, orphanAge time.Duration, result *protocol.ArtifactsPruneResult) {
	codexFD, codexErr := openExistingManagedDirectory(root, "sessions", "codex")
	if codexErr != nil {
		return
	}
	defer unix.Close(codexFD)

	entries, err := readManagedDirectoryEntries(codexFD)
	if err != nil {
		return
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	now := time.Now().UTC()
	for _, entry := range entries {
		name := entry.Name()
		if name == "" || name == "." || name == ".." {
			continue
		}
		if protectedCodexHomes[name] || s.activeExecution(name) != nil {
			continue
		}
		if _, err := store.Get(name); err == nil {
			continue
		} else if !errors.Is(err, jobstore.ErrNotFound) {
			continue
		}
		homePath := filepath.Join(root, "sessions", "codex", name)
		homeFD, err := openManagedDirectoryAt(codexFD, name)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			addPruneSkip(result, protocol.PruneSkip{JobID: name, Path: homePath, Reason: err.Error()})
			continue
		}
		modTime, statErr := managedFDModTime(homeFD)
		if statErr != nil {
			_ = unix.Close(homeFD)
			addPruneSkip(result, protocol.PruneSkip{JobID: name, Path: homePath, Reason: statErr.Error()})
			continue
		}
		if now.Before(modTime.Add(orphanAge)) {
			_ = unix.Close(homeFD)
			addPruneSkip(result, protocol.PruneSkip{
				JobID:  name,
				Path:   homePath,
				Reason: fmt.Sprintf("orphaned codex session is younger than the %s retention threshold", orphanAge),
			})
			continue
		}
		pruneOpenedCodexSessionDir(codexFD, name, homePath, homeFD, dryRun, result)
	}
}

func managedFDModTime(fd int) (time.Time, error) {
	copyFD, err := unix.Dup(fd)
	if err != nil {
		return time.Time{}, err
	}
	file := os.NewFile(uintptr(copyFD), "managed directory")
	info, statErr := file.Stat()
	closeErr := file.Close()
	if statErr != nil {
		return time.Time{}, statErr
	}
	if closeErr != nil {
		return time.Time{}, closeErr
	}
	return info.ModTime().UTC(), nil
}
