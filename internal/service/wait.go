//go:build darwin || linux

package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

type jobWaitCursor struct {
	FinishedSeq    uint64           `json:"fs,omitempty"`
	FirstChecked   []uint64         `json:"cs,omitempty"`
	QueuedNotified []uint64         `json:"ls,omitempty"`
	QuietCheckedAt map[uint64]int64 `json:"qs,omitempty"`

	LegacyFinished       []string         `json:"f,omitempty"`
	LegacyFirstChecked   []string         `json:"c,omitempty"`
	LegacyQueuedNotified []string         `json:"l,omitempty"`
	LegacyQuietCheckedAt map[string]int64 `json:"q,omitempty"`
}

func encodeJobWaitCursor(cursor jobWaitCursor) string {
	normalized := jobWaitCursor{
		FinishedSeq:    cursor.FinishedSeq,
		FirstChecked:   uniqueSortedUint64s(cursor.FirstChecked),
		QueuedNotified: uniqueSortedUint64s(cursor.QueuedNotified),
	}
	if len(cursor.QuietCheckedAt) > 0 {
		quiet := make(map[uint64]int64, len(cursor.QuietCheckedAt))
		for seq, ts := range cursor.QuietCheckedAt {
			if seq == 0 {
				continue
			}
			quiet[seq] = ts
		}
		if len(quiet) > 0 {
			normalized.QuietCheckedAt = quiet
		}
	}
	raw, _ := json.Marshal(normalized)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeJobWaitCursor(value string) (jobWaitCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return jobWaitCursor{}, errors.New("cursor is invalid")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return jobWaitCursor{}, errors.New("cursor is invalid")
	}
	var cursor jobWaitCursor
	if err := decodeStrict(trimmed, &cursor); err != nil {
		return jobWaitCursor{}, errors.New("cursor is invalid")
	}
	for _, seq := range cursor.FirstChecked {
		if seq == 0 {
			return jobWaitCursor{}, errors.New("cursor is invalid")
		}
	}
	for _, seq := range cursor.QueuedNotified {
		if seq == 0 {
			return jobWaitCursor{}, errors.New("cursor is invalid")
		}
	}
	if _, hasZero := cursor.QuietCheckedAt[0]; hasZero {
		return jobWaitCursor{}, errors.New("cursor is invalid")
	}
	cursor.FirstChecked = uniqueSortedUint64s(cursor.FirstChecked)
	cursor.QueuedNotified = uniqueSortedUint64s(cursor.QueuedNotified)
	if len(cursor.QuietCheckedAt) == 0 {
		cursor.QuietCheckedAt = nil
	}
	cursor.LegacyFinished = uniqueSortedStrings(cursor.LegacyFinished)
	cursor.LegacyFirstChecked = uniqueSortedStrings(cursor.LegacyFirstChecked)
	cursor.LegacyQueuedNotified = uniqueSortedStrings(cursor.LegacyQueuedNotified)
	if len(cursor.LegacyQuietCheckedAt) == 0 {
		cursor.LegacyQuietCheckedAt = nil
	}
	return cursor, nil
}

func uniqueSortedUint64s(values []uint64) []uint64 {
	if len(values) == 0 {
		return nil
	}
	out := make([]uint64, 0, len(values))
	for _, value := range values {
		if value == 0 {
			continue
		}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func uniqueSortedStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, dup := seen[value]; dup {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	return out
}

func validateJobWaitParams(params protocol.JobWaitParams) error {
	hasJobIDs := len(params.JobIDs) > 0
	hasFilter := params.WorkspaceKey != "" || len(params.Tags) > 0
	if !hasJobIDs && !hasFilter {
		return errors.New("job.wait requires jobIds, workspaceKey, or tags")
	}
	if hasJobIDs && hasFilter {
		return errors.New("jobIds cannot be combined with workspaceKey or tags")
	}
	for _, id := range params.JobIDs {
		if strings.TrimSpace(id) == "" {
			return errors.New("jobIds must not contain empty job IDs")
		}
	}
	if params.TimeoutMS <= 0 || params.TimeoutMS > protocol.MaxTimeout.Milliseconds() {
		return fmt.Errorf("timeoutMs must be between 1 and %d", protocol.MaxTimeout.Milliseconds())
	}
	if params.QuietAfterMS < 0 {
		return errors.New("quietAfterMs must not be negative")
	}
	if params.QueuedAfterMS < 0 {
		return errors.New("queuedAfterMs must not be negative")
	}
	if params.FirstCheckAfterMS < 0 {
		return errors.New("firstCheckAfterMs must not be negative")
	}
	if params.IgnoreFinished && params.Cursor != "" {
		return errors.New("ignoreFinished cannot be combined with cursor")
	}
	return nil
}

func (s *Server) waitNow() time.Time {
	if s != nil && s.waitNowFn != nil {
		return s.waitNowFn().UTC()
	}
	return time.Now().UTC()
}

func (s *Server) waitPollIntervalOrDefault() time.Duration {
	if s != nil && s.waitPollInterval > 0 {
		return s.waitPollInterval
	}
	return defaultWaitPollInterval
}

type waitCandidate struct {
	record jobstore.Record
	tags   map[string]string
}

type waitSnapshot struct {
	candidates       []waitCandidate
	terminalSeq      uint64
	allRecords       []jobstore.Record
	allRecordsLoaded bool
}

func migrateLegacyWaitCursor(store *jobstore.Store, cursor *jobWaitCursor) error {
	if len(cursor.LegacyFirstChecked) == 0 && len(cursor.LegacyQueuedNotified) == 0 && len(cursor.LegacyQuietCheckedAt) == 0 {
		return nil
	}
	resolved := make(map[string]*jobstore.Record)
	lookup := func(jobID string) (jobstore.Record, bool, error) {
		if rec, ok := resolved[jobID]; ok {
			if rec == nil {
				return jobstore.Record{}, false, nil
			}
			return *rec, true, nil
		}
		rec, err := store.Get(jobID)
		if err != nil {
			if errors.Is(err, jobstore.ErrNotFound) || errors.Is(err, jobstore.ErrInvalid) {
				resolved[jobID] = nil
				return jobstore.Record{}, false, nil
			}
			return jobstore.Record{}, false, err
		}
		copyRec := rec
		resolved[jobID] = &copyRec
		return rec, true, nil
	}

	for _, jobID := range cursor.LegacyFirstChecked {
		record, found, err := lookup(jobID)
		if err != nil {
			return err
		}
		if found && record.Seq > 0 && projectedState(record) == protocol.PublicStateRunning {
			cursor.FirstChecked = append(cursor.FirstChecked, record.Seq)
		}
	}
	for _, jobID := range cursor.LegacyQueuedNotified {
		record, found, err := lookup(jobID)
		if err != nil {
			return err
		}
		if found && record.Seq > 0 && projectedState(record) == protocol.PublicStateQueued {
			cursor.QueuedNotified = append(cursor.QueuedNotified, record.Seq)
		}
	}
	for jobID, ts := range cursor.LegacyQuietCheckedAt {
		record, found, err := lookup(jobID)
		if err != nil {
			return err
		}
		if found && record.Seq > 0 && projectedState(record) == protocol.PublicStateRunning {
			if cursor.QuietCheckedAt == nil {
				cursor.QuietCheckedAt = make(map[uint64]int64)
			}
			if existing, ok := cursor.QuietCheckedAt[record.Seq]; !ok || ts > existing {
				cursor.QuietCheckedAt[record.Seq] = ts
			}
		}
	}

	cursor.FirstChecked = uniqueSortedUint64s(cursor.FirstChecked)
	cursor.QueuedNotified = uniqueSortedUint64s(cursor.QueuedNotified)
	cursor.LegacyFirstChecked = nil
	cursor.LegacyQueuedNotified = nil
	cursor.LegacyQuietCheckedAt = nil
	return nil
}

func (s *Server) handleJobWait(ctx context.Context, raw json.RawMessage) requestOutcome {
	if ctx == nil {
		ctx = context.Background()
	}
	var params protocol.JobWaitParams
	if err := decodeStrict(raw, &params); err != nil {
		return s.enrichUnknownFieldOutcome(invalidParams(err))
	}
	if err := validateJobWaitParams(params); err != nil {
		return invalidParams(err)
	}
	var cursor jobWaitCursor
	if params.Cursor != "" {
		decoded, err := decodeJobWaitCursor(params.Cursor)
		if err != nil {
			return invalidParams(err)
		}
		cursor = decoded
	}

	store, err := s.ensureJobStore()
	if err != nil {
		return jobStoreUnavailable("open job store", err)
	}

	if err := migrateLegacyWaitCursor(store, &cursor); err != nil {
		return jobStoreUnavailable("migrate wait cursor", err)
	}

	if params.IgnoreFinished && params.Cursor == "" {
		snapshot, errOutcome := s.loadWaitCandidates(store, params)
		if errOutcome != nil {
			return *errOutcome
		}
		cursor.FinishedSeq = snapshot.terminalSeq
	}

	requestDeadline := s.waitNow().Add(time.Duration(params.TimeoutMS) * time.Millisecond)

	for {
		waitCh := s.waitersChannel()
		if s.isDraining() {
			return requestOutcome{err: protocol.NewError(protocol.ErrorDaemonDraining, "daemon is draining", protocol.ErrorData{})}
		}
		if err := ctx.Err(); err != nil {
			return requestOutcome{err: protocol.NewError(protocol.ErrorBackendUnavailable, "wait canceled: "+err.Error(), protocol.ErrorData{})}
		}

		now := s.waitNow()
		snapshot, errOutcome := s.loadWaitCandidates(store, params)
		if errOutcome != nil {
			return *errOutcome
		}

		pruneQueuedNotifiedInPlace(snapshot.candidates, &cursor)
		events, nextWakeup := s.evaluateWaitCandidates(snapshot.candidates, params, cursor, now)
		if len(events) > 0 {
			s.finalizeWaitCursor(store, snapshot, events, &cursor, now)
			return requestOutcome{result: protocol.JobWaitResult{
				Events:   events,
				Cursor:   encodeJobWaitCursor(cursor),
				TimedOut: false,
			}}
		}

		if !now.Before(requestDeadline) {
			s.finalizeWaitCursor(store, snapshot, nil, &cursor, now)
			return requestOutcome{result: protocol.JobWaitResult{
				Events:   []protocol.WaitEventWire{},
				Cursor:   encodeJobWaitCursor(cursor),
				TimedOut: true,
			}}
		}

		wakeAt := requestDeadline
		if !nextWakeup.IsZero() && nextWakeup.Before(wakeAt) {
			wakeAt = nextWakeup
		}
		delay := wakeAt.Sub(now)
		if delay <= 0 {
			delay = time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-waitCh:
			timer.Stop()
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return requestOutcome{err: protocol.NewError(protocol.ErrorBackendUnavailable, "wait canceled: "+ctx.Err().Error(), protocol.ErrorData{})}
		}
	}
}

func (s *Server) loadWaitCandidates(store *jobstore.Store, params protocol.JobWaitParams) (waitSnapshot, *requestOutcome) {
	if len(params.JobIDs) > 0 {
		records, terminalSeq, missingID, err := store.GetManySnapshot(params.JobIDs)
		if err != nil {
			if errors.Is(err, jobstore.ErrNotFound) {
				out := requestOutcome{err: unknownJobError(missingID)}
				return waitSnapshot{}, &out
			}
			out := jobStoreUnavailable("get job", err)
			return waitSnapshot{}, &out
		}
		candidates := make([]waitCandidate, 0, len(records))
		for _, record := range records {
			spec, _, err := taskSpecForProjection(record)
			if err != nil {
				out := jobStoreUnavailable("project job record", err)
				return waitSnapshot{}, &out
			}
			candidates = append(candidates, waitCandidate{record: record, tags: cloneTagsFromSpec(spec)})
		}
		sortWaitCandidates(candidates)
		return waitSnapshot{candidates: candidates, terminalSeq: terminalSeq}, nil
	}

	records, terminalSeq, err := store.ListSnapshot()
	if err != nil {
		out := jobStoreUnavailable("list jobs", err)
		return waitSnapshot{}, &out
	}
	filterParams := protocol.JobListParams{
		WorkspaceKey: params.WorkspaceKey,
		Tags:         params.Tags,
	}
	candidates := make([]waitCandidate, 0, len(records))
	for _, record := range records {
		spec, _, err := taskSpecForProjection(record)
		if err != nil {
			out := jobStoreUnavailable("project job summary", err)
			return waitSnapshot{}, &out
		}
		if !jobListMatches(record, spec, filterParams) {
			continue
		}
		candidates = append(candidates, waitCandidate{record: record, tags: cloneTagsFromSpec(spec)})
	}
	sortWaitCandidates(candidates)
	return waitSnapshot{
		candidates:       candidates,
		terminalSeq:      terminalSeq,
		allRecords:       records,
		allRecordsLoaded: true,
	}, nil
}

func sortWaitCandidates(candidates []waitCandidate) {
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].record.CreatedAt.Equal(candidates[j].record.CreatedAt) {
			return candidates[i].record.JobID < candidates[j].record.JobID
		}
		return candidates[i].record.CreatedAt.Before(candidates[j].record.CreatedAt)
	})
}

func cloneTagsFromSpec(spec protocol.TaskSpec) map[string]string {
	if spec.Tags == nil || len(*spec.Tags) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(*spec.Tags))
	for k, v := range *spec.Tags {
		cloned[k] = v
	}
	return cloned
}

func (s *Server) evaluateWaitCandidates(candidates []waitCandidate, params protocol.JobWaitParams, cursor jobWaitCursor, now time.Time) ([]protocol.WaitEventWire, time.Time) {
	legacyFinishedSet := stringSet(cursor.LegacyFinished)
	firstCheckedSet := uint64Set(cursor.FirstChecked)
	queuedNotifiedSet := uint64Set(cursor.QueuedNotified)

	quietAfter := time.Duration(params.QuietAfterMS) * time.Millisecond
	queuedAfter := time.Duration(params.QueuedAfterMS) * time.Millisecond
	firstCheckAfter := time.Duration(params.FirstCheckAfterMS) * time.Millisecond
	pollInterval := s.waitPollIntervalOrDefault()

	var events []protocol.WaitEventWire
	var nextWakeup time.Time
	schedule := func(at time.Time) {
		if at.IsZero() {
			return
		}
		if nextWakeup.IsZero() || at.Before(nextWakeup) {
			nextWakeup = at
		}
	}

	for _, candidate := range candidates {
		record := candidate.record
		state := projectedState(record)

		var liveness protocol.Liveness
		var lastActivityAt *time.Time
		if state == protocol.PublicStateRunning {
			if activity, active := s.ItemActivity(record.JobID); active && !activity.LastActivityAt.IsZero() {
				at := activity.LastActivityAt
				lastActivityAt = &at
			}
			claim := record.ProcessClaim
			if claim == nil {
				if run := s.activeExecution(record.JobID); run != nil {
					claim = run.currentProcessClaim()
				}
			}
			if claim != nil {
				liveness = s.exactClaimDiagnostic(claim).liveness
			}
		}

		makeEvent := func(kind protocol.WaitEventKind) protocol.WaitEventWire {
			return protocol.WaitEventWire{
				Event:          kind,
				JobID:          record.JobID,
				Backend:        record.Backend,
				State:          state,
				Liveness:       liveness,
				Tags:           candidate.tags,
				QueuedAt:       record.CreatedAt,
				StartedAt:      record.StartedAt,
				LastActivityAt: lastActivityAt,
				FinishedAt:     record.FinishedAt,
			}
		}

		terminalReported := (record.TerminalSeq > 0 && record.TerminalSeq <= cursor.FinishedSeq) || legacyFinishedSet[record.JobID]

		// 1) finished
		if (state == protocol.PublicStateCompleted || state == protocol.PublicStateFailed || state == protocol.PublicStateCanceled) && !terminalReported {
			events = append(events, makeEvent(protocol.WaitEventFinished))
			continue
		}

		// 2) process_gone
		if state == protocol.PublicStateUnknown {
			if !terminalReported {
				events = append(events, makeEvent(protocol.WaitEventProcessGone))
			}
			continue
		}
		if state == protocol.PublicStateRunning && liveness == protocol.LivenessGone {
			events = append(events, makeEvent(protocol.WaitEventProcessGone))
			continue
		}

		// 3) quiet
		if quietAfter > 0 && state == protocol.PublicStateRunning {
			baseline := record.UpdatedAt
			if lastActivityAt != nil && !lastActivityAt.IsZero() {
				baseline = *lastActivityAt
			}
			if checkedMS, ok := cursor.QuietCheckedAt[record.Seq]; ok {
				checkedAt := time.UnixMilli(checkedMS).UTC()
				if checkedAt.After(baseline) {
					baseline = checkedAt
				}
			}
			if now.Sub(baseline) >= quietAfter {
				events = append(events, makeEvent(protocol.WaitEventQuiet))
				continue
			}
			schedule(baseline.Add(quietAfter))
		}

		// 4) queued_too_long
		if queuedAfter > 0 && state == protocol.PublicStateQueued && !queuedNotifiedSet[record.Seq] {
			if now.Sub(record.CreatedAt) > queuedAfter {
				events = append(events, makeEvent(protocol.WaitEventQueuedTooLong))
				continue
			}
			schedule(record.CreatedAt.Add(queuedAfter + time.Millisecond))
		}

		// 5) first_check
		if firstCheckAfter > 0 && state == protocol.PublicStateRunning && record.StartedAt != nil && !firstCheckedSet[record.Seq] {
			if now.Sub(*record.StartedAt) >= firstCheckAfter {
				events = append(events, makeEvent(protocol.WaitEventFirstCheck))
				continue
			}
			schedule(record.StartedAt.Add(firstCheckAfter))
		}

		if state == protocol.PublicStateRunning {
			schedule(now.Add(pollInterval))
		}
	}

	return events, nextWakeup
}

func (s *Server) finalizeWaitCursor(store *jobstore.Store, snapshot waitSnapshot, events []protocol.WaitEventWire, cursor *jobWaitCursor, now time.Time) {
	if len(events) > 0 {
		seqByJobID := make(map[string]uint64, len(snapshot.candidates))
		for _, candidate := range snapshot.candidates {
			seqByJobID[candidate.record.JobID] = candidate.record.Seq
		}
		for _, ev := range events {
			seq := seqByJobID[ev.JobID]
			if seq == 0 {
				continue
			}
			switch ev.Event {
			case protocol.WaitEventFirstCheck:
				cursor.FirstChecked = append(cursor.FirstChecked, seq)
			case protocol.WaitEventQueuedTooLong:
				cursor.QueuedNotified = append(cursor.QueuedNotified, seq)
			case protocol.WaitEventQuiet:
				if cursor.QuietCheckedAt == nil {
					cursor.QuietCheckedAt = make(map[uint64]int64)
				}
				cursor.QuietCheckedAt[seq] = now.UnixMilli()
			}
		}
	}
	if snapshot.terminalSeq > cursor.FinishedSeq {
		cursor.FinishedSeq = snapshot.terminalSeq
	}
	cursor.LegacyFinished = nil
	cursor.FirstChecked = uniqueSortedUint64s(cursor.FirstChecked)
	cursor.QueuedNotified = uniqueSortedUint64s(cursor.QueuedNotified)
	s.pruneWaitCursor(store, snapshot, cursor)
}

func (s *Server) pruneWaitCursor(store *jobstore.Store, snapshot waitSnapshot, cursor *jobWaitCursor) {
	if len(cursor.FirstChecked) == 0 && len(cursor.QueuedNotified) == 0 && len(cursor.QuietCheckedAt) == 0 {
		return
	}
	complete := snapshot.allRecordsLoaded
	var stateBySeq map[uint64]protocol.PublicState
	if complete {
		stateBySeq = make(map[uint64]protocol.PublicState, len(snapshot.allRecords))
		for _, record := range snapshot.allRecords {
			if record.Seq > 0 {
				stateBySeq[record.Seq] = projectedState(record)
			}
		}
	} else {
		stateBySeq = make(map[uint64]protocol.PublicState, len(snapshot.candidates))
		for _, candidate := range snapshot.candidates {
			if candidate.record.Seq > 0 {
				stateBySeq[candidate.record.Seq] = projectedState(candidate.record)
			}
		}
	}
	var listFailed bool
	lookupState := func(seq uint64) (protocol.PublicState, bool, bool) {
		if state, ok := stateBySeq[seq]; ok {
			return state, true, true
		}
		if complete {
			return "", false, true
		}
		if listFailed {
			return "", false, false
		}
		records, err := store.List()
		if err != nil {
			listFailed = true
			return "", false, false
		}
		for _, record := range records {
			if record.Seq > 0 {
				stateBySeq[record.Seq] = projectedState(record)
			}
		}
		complete = true
		state, ok := stateBySeq[seq]
		return state, ok, true
	}

	if len(cursor.FirstChecked) > 0 {
		kept := cursor.FirstChecked[:0]
		for _, seq := range cursor.FirstChecked {
			state, exists, ok := lookupState(seq)
			if !ok || (exists && state == protocol.PublicStateRunning) {
				kept = append(kept, seq)
			}
		}
		if len(kept) == 0 {
			cursor.FirstChecked = nil
		} else {
			cursor.FirstChecked = kept
		}
	}

	if len(cursor.QueuedNotified) > 0 {
		kept := cursor.QueuedNotified[:0]
		for _, seq := range cursor.QueuedNotified {
			state, exists, ok := lookupState(seq)
			if !ok || (exists && state == protocol.PublicStateQueued) {
				kept = append(kept, seq)
			}
		}
		if len(kept) == 0 {
			cursor.QueuedNotified = nil
		} else {
			cursor.QueuedNotified = kept
		}
	}

	for seq := range cursor.QuietCheckedAt {
		state, exists, ok := lookupState(seq)
		if !ok {
			continue
		}
		if !exists || state != protocol.PublicStateRunning {
			delete(cursor.QuietCheckedAt, seq)
		}
	}
	if len(cursor.QuietCheckedAt) == 0 {
		cursor.QuietCheckedAt = nil
	}
}

func stringSet(values []string) map[string]bool {
	if len(values) == 0 {
		return nil
	}
	set := make(map[string]bool, len(values))
	for _, value := range values {
		set[value] = true
	}
	return set
}

func uint64Set(values []uint64) map[uint64]bool {
	if len(values) == 0 {
		return nil
	}
	set := make(map[uint64]bool, len(values))
	for _, value := range values {
		set[value] = true
	}
	return set
}

func pruneQueuedNotifiedInPlace(candidates []waitCandidate, cursor *jobWaitCursor) {
	if len(cursor.QueuedNotified) == 0 {
		return
	}
	bySeq := make(map[uint64]protocol.PublicState, len(candidates))
	for _, candidate := range candidates {
		if candidate.record.Seq > 0 {
			bySeq[candidate.record.Seq] = projectedState(candidate.record)
		}
	}
	kept := cursor.QueuedNotified[:0]
	for _, seq := range cursor.QueuedNotified {
		if state, ok := bySeq[seq]; ok && state != protocol.PublicStateQueued {
			continue
		}
		kept = append(kept, seq)
	}
	if len(kept) == 0 {
		cursor.QueuedNotified = nil
	} else {
		cursor.QueuedNotified = kept
	}
}
