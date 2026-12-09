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
	result, err := s.pruneArtifactRecords(store, root, records, dryRun, successfulAge, failedAge)
	if err != nil {
		return result, err
	}
	s.pruneOrphanCodexHomes(store, root, dryRun, failedAge, &result)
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
		page, err := s.pruneArtifactRecords(store, root, records, false, defaultSuccessfulPruneAge, defaultFailedPruneAge)
		if err != nil {
			return result, err
		}
		mergePruneDetails(&result, page)
		result.RemovedBytes += page.RemovedBytes
		if !more {
			s.pruneOrphanCodexHomes(store, root, false, defaultFailedPruneAge, &result)
			return result, nil
		}
		after = next
	}
}

func (s *Server) pruneArtifactRecords(store *jobstore.Store, root string, records []jobstore.Record, dryRun bool, successfulAge, failedAge time.Duration) (protocol.ArtifactsPruneResult, error) {
	result := emptyPruneResult(dryRun, successfulAge, failedAge)
	logsFD, logsErr := openExistingManagedDirectory(root, "artifacts", "logs")
	if logsErr == nil {
		defer unix.Close(logsFD)
	} else {
		logsFD = -1
	}
	codexFD, codexErr := openExistingManagedDirectory(root, "sessions", "codex")
	if codexErr == nil {
		defer unix.Close(codexFD)
	} else {
		codexFD = -1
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

		if codexFD >= 0 {
			s.pruneCodexHomeForJob(store, root, codexFD, record.JobID, now, successfulAge, failedAge, dryRun, &result)
		} else if codexErr != nil && !errors.Is(codexErr, unix.ENOENT) && record.Backend == "codex" {
			addPruneSkip(&result, protocol.PruneSkip{
				JobID:  record.JobID,
				Path:   filepath.Join(root, "sessions", "codex"),
				Reason: "open owned Codex sessions directory: " + codexErr.Error(),
			})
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

func codexHomeEligibleForRemoval(record jobstore.Record) bool {
	if record.Cleanup != protocol.CleanupClean {
		return false
	}
	if record.SessionDiscardedAt != nil {
		return true
	}
	return !record.SessionHomeRetained() || strings.TrimSpace(record.BackendSessionID) == ""
}

// pruneCodexHomeForJob serializes Codex home inspection and deletion against
// resume admission and session disposal so a conversation resumed mid-pass
// cannot have its active home cleaned or removed.
func (s *Server) pruneCodexHomeForJob(store *jobstore.Store, root string, codexFD int, jobID string, now time.Time, successfulAge, failedAge time.Duration, dryRun bool, result *protocol.ArtifactsPruneResult) {
	if jobID == "" || filepath.Base(jobID) != jobID || jobID == "." || jobID == ".." {
		return
	}
	var stat unix.Stat_t
	if err := unix.Fstatat(codexFD, jobID, &stat, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, unix.ENOENT) {
		return
	}
	if s.beforePruneCodexHome != nil {
		s.beforePruneCodexHome(jobID)
	}
	s.discardMu.Lock()
	defer s.discardMu.Unlock()
	s.submissionMu.Lock()
	defer s.submissionMu.Unlock()

	protected, latest, exists, err := s.isCodexHomeProtectedLocked(store, jobID)
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{
			JobID:  jobID,
			Path:   filepath.Join(root, "sessions", "codex", jobID),
			Reason: "inspect Codex lineage: " + err.Error(),
		})
		return
	}
	if protected || !exists || !latest.State.IsTerminal() || latest.FinishedAt == nil {
		return
	}
	threshold := failedAge
	if latest.State == protocol.PublicStateCompleted {
		threshold = successfulAge
	}
	pastRetentionThreshold := !now.Before(latest.FinishedAt.Add(threshold))
	if pastRetentionThreshold && codexHomeEligibleForRemoval(latest) {
		s.pruneCodexSessionDir(root, codexFD, jobID, dryRun, result)
		return
	}
	s.pruneCodexHomeCache(root, codexFD, jobID, dryRun, result)
}

// isCodexHomeProtectedLocked checks whether jobID's owned Codex home is in use
// or protected by cleanup uncertainty. Caller holds discardMu and submissionMu.
func (s *Server) isCodexHomeProtectedLocked(store *jobstore.Store, jobID string) (bool, jobstore.Record, bool, error) {
	records, active, err := s.lineageSnapshot(store)
	if err != nil {
		return false, jobstore.Record{}, false, err
	}
	latest, exists := records[jobID]
	if active[jobID] {
		return true, latest, exists, nil
	}
	s.codexHomesMu.Lock()
	for id, home := range s.managedCodexHomes {
		if id == jobID || (home != nil && home.name == jobID) {
			s.codexHomesMu.Unlock()
			return true, latest, exists, nil
		}
	}
	s.codexHomesMu.Unlock()

	for _, record := range records {
		if record.State.IsTerminal() && !record.Starting && !active[record.JobID] && record.Cleanup == protocol.CleanupClean {
			continue
		}
		if record.JobID == jobID {
			return true, latest, exists, nil
		}
		seen := map[string]bool{record.JobID: true}
		current := record
		for {
			spec, err := taskSpecFromRecord(current)
			if err != nil || spec.ResumeJobID == "" {
				break
			}
			if spec.ResumeJobID == jobID {
				return true, latest, exists, nil
			}
			if seen[spec.ResumeJobID] {
				break
			}
			seen[spec.ResumeJobID] = true
			parent, ok := records[spec.ResumeJobID]
			if !ok {
				break
			}
			current = parent
		}
	}
	return false, latest, exists, nil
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

func (s *Server) pruneOrphanCodexHomes(store *jobstore.Store, root string, dryRun bool, orphanAge time.Duration, result *protocol.ArtifactsPruneResult) {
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
		if _, err := store.Get(name); err == nil {
			continue
		} else if !errors.Is(err, jobstore.ErrNotFound) {
			continue
		}
		s.pruneOrphanCodexHome(store, root, codexFD, name, now, orphanAge, dryRun, result)
	}
}

func (s *Server) pruneOrphanCodexHome(store *jobstore.Store, root string, codexFD int, name string, now time.Time, orphanAge time.Duration, dryRun bool, result *protocol.ArtifactsPruneResult) {
	if s.beforePruneCodexHome != nil {
		s.beforePruneCodexHome(name)
	}
	s.discardMu.Lock()
	defer s.discardMu.Unlock()
	s.submissionMu.Lock()
	defer s.submissionMu.Unlock()

	homePath := filepath.Join(root, "sessions", "codex", name)
	protected, _, exists, err := s.isCodexHomeProtectedLocked(store, name)
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: name, Path: homePath, Reason: "inspect Codex lineage: " + err.Error()})
		return
	}
	if protected || exists {
		return
	}
	homeFD, err := openManagedDirectoryAt(codexFD, name)
	if errors.Is(err, unix.ENOENT) {
		return
	}
	if err != nil {
		addPruneSkip(result, protocol.PruneSkip{JobID: name, Path: homePath, Reason: err.Error()})
		return
	}
	modTime, statErr := managedFDModTime(homeFD)
	if statErr != nil {
		_ = unix.Close(homeFD)
		addPruneSkip(result, protocol.PruneSkip{JobID: name, Path: homePath, Reason: statErr.Error()})
		return
	}
	if now.Before(modTime.Add(orphanAge)) {
		_ = unix.Close(homeFD)
		addPruneSkip(result, protocol.PruneSkip{
			JobID:  name,
			Path:   homePath,
			Reason: fmt.Sprintf("orphaned codex session is younger than the %s retention threshold", orphanAge),
		})
		return
	}
	pruneOpenedCodexSessionDir(codexFD, name, homePath, homeFD, dryRun, result)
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
