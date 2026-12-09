//go:build darwin || linux

package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

type jobWaitCursor struct {
	Finished       []string         `json:"f,omitempty"`
	FirstChecked   []string         `json:"c,omitempty"`
	QueuedNotified []string         `json:"l,omitempty"`
	QuietCheckedAt map[string]int64 `json:"q,omitempty"`
}

func encodeJobWaitCursor(cursor jobWaitCursor) string {
	normalized := jobWaitCursor{
		Finished:       uniqueSortedStrings(cursor.Finished),
		FirstChecked:   uniqueSortedStrings(cursor.FirstChecked),
		QueuedNotified: uniqueSortedStrings(cursor.QueuedNotified),
	}
	if len(cursor.QuietCheckedAt) > 0 {
		normalized.QuietCheckedAt = cursor.QuietCheckedAt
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
	cursor.Finished = uniqueSortedStrings(cursor.Finished)
	cursor.FirstChecked = uniqueSortedStrings(cursor.FirstChecked)
	cursor.QueuedNotified = uniqueSortedStrings(cursor.QueuedNotified)
	return cursor, nil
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

	if params.IgnoreFinished && params.Cursor == "" {
		candidates, errOutcome := s.loadWaitCandidates(store, params)
		if errOutcome != nil {
			return *errOutcome
		}
		for _, candidate := range candidates {
			if projectedState(candidate.record).IsTerminal() {
				cursor.Finished = append(cursor.Finished, candidate.record.JobID)
			}
		}
		cursor.Finished = uniqueSortedStrings(cursor.Finished)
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
		candidates, errOutcome := s.loadWaitCandidates(store, params)
		if errOutcome != nil {
			return *errOutcome
		}

		pruneQueuedNotifiedInPlace(candidates, &cursor)
		events, nextWakeup := s.evaluateWaitCandidates(candidates, params, cursor, now)
		if len(events) > 0 {
			s.finalizeWaitCursor(store, candidates, events, &cursor, now)
			return requestOutcome{result: protocol.JobWaitResult{
				Events:   events,
				Cursor:   encodeJobWaitCursor(cursor),
				TimedOut: false,
			}}
		}

		if !now.Before(requestDeadline) {
			s.pruneWaitCursor(store, candidates, &cursor)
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

func (s *Server) loadWaitCandidates(store *jobstore.Store, params protocol.JobWaitParams) ([]waitCandidate, *requestOutcome) {
	if len(params.JobIDs) > 0 {
		seen := make(map[string]struct{}, len(params.JobIDs))
		candidates := make([]waitCandidate, 0, len(params.JobIDs))
		for _, id := range params.JobIDs {
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			record, err := store.Get(id)
			if err != nil {
				if errors.Is(err, jobstore.ErrNotFound) {
					out := requestOutcome{err: unknownJobError(id)}
					return nil, &out
				}
				out := jobStoreUnavailable("get job", err)
				return nil, &out
			}
			spec, _, err := taskSpecForProjection(record)
			if err != nil {
				out := jobStoreUnavailable("project job record", err)
				return nil, &out
			}
			candidates = append(candidates, waitCandidate{record: record, tags: cloneTagsFromSpec(spec)})
		}
		sortWaitCandidates(candidates)
		return candidates, nil
	}

	records, err := store.List()
	if err != nil {
		out := jobStoreUnavailable("list jobs", err)
		return nil, &out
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
			return nil, &out
		}
		if !jobListMatches(record, spec, filterParams) {
			continue
		}
		candidates = append(candidates, waitCandidate{record: record, tags: cloneTagsFromSpec(spec)})
	}
	sortWaitCandidates(candidates)
	return candidates, nil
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
	finishedSet := stringSet(cursor.Finished)
	firstCheckedSet := stringSet(cursor.FirstChecked)
	queuedNotifiedSet := stringSet(cursor.QueuedNotified)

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

		// 1) finished
		if (state == protocol.PublicStateCompleted || state == protocol.PublicStateFailed || state == protocol.PublicStateCanceled) && !finishedSet[record.JobID] {
			events = append(events, makeEvent(protocol.WaitEventFinished))
			continue
		}

		// 2) process_gone
		if state == protocol.PublicStateUnknown {
			if !finishedSet[record.JobID] {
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
			if checkedMS, ok := cursor.QuietCheckedAt[record.JobID]; ok {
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
		if queuedAfter > 0 && state == protocol.PublicStateQueued && !queuedNotifiedSet[record.JobID] {
			if now.Sub(record.CreatedAt) > queuedAfter {
				events = append(events, makeEvent(protocol.WaitEventQueuedTooLong))
				continue
			}
			schedule(record.CreatedAt.Add(queuedAfter + time.Millisecond))
		}

		// 5) first_check
		if firstCheckAfter > 0 && state == protocol.PublicStateRunning && record.StartedAt != nil && !firstCheckedSet[record.JobID] {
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

func (s *Server) finalizeWaitCursor(store *jobstore.Store, candidates []waitCandidate, events []protocol.WaitEventWire, cursor *jobWaitCursor, now time.Time) {
	for _, ev := range events {
		switch ev.Event {
		case protocol.WaitEventFinished:
			cursor.Finished = append(cursor.Finished, ev.JobID)
		case protocol.WaitEventProcessGone:
			if ev.State == protocol.PublicStateUnknown {
				cursor.Finished = append(cursor.Finished, ev.JobID)
			}
		case protocol.WaitEventFirstCheck:
			cursor.FirstChecked = append(cursor.FirstChecked, ev.JobID)
		case protocol.WaitEventQueuedTooLong:
			cursor.QueuedNotified = append(cursor.QueuedNotified, ev.JobID)
		case protocol.WaitEventQuiet:
			if cursor.QuietCheckedAt == nil {
				cursor.QuietCheckedAt = make(map[string]int64)
			}
			cursor.QuietCheckedAt[ev.JobID] = now.UnixMilli()
		}
	}
	cursor.Finished = uniqueSortedStrings(cursor.Finished)
	cursor.FirstChecked = uniqueSortedStrings(cursor.FirstChecked)
	cursor.QueuedNotified = uniqueSortedStrings(cursor.QueuedNotified)
	s.pruneWaitCursor(store, candidates, cursor)
}

func (s *Server) pruneWaitCursor(store *jobstore.Store, candidates []waitCandidate, cursor *jobWaitCursor) {
	if len(cursor.QuietCheckedAt) == 0 && len(cursor.QueuedNotified) == 0 {
		return
	}
	byID := make(map[string]jobstore.Record, len(candidates))
	for _, candidate := range candidates {
		byID[candidate.record.JobID] = candidate.record
	}
	lookup := func(jobID string) (jobstore.Record, bool, error) {
		if record, ok := byID[jobID]; ok {
			return record, true, nil
		}
		loaded, err := store.Get(jobID)
		if err != nil {
			if errors.Is(err, jobstore.ErrNotFound) {
				return jobstore.Record{}, false, nil
			}
			return jobstore.Record{}, false, err
		}
		byID[jobID] = loaded
		return loaded, true, nil
	}

	for jobID := range cursor.QuietCheckedAt {
		record, exists, err := lookup(jobID)
		if err != nil {
			continue
		}
		if !exists || projectedState(record).IsTerminal() {
			delete(cursor.QuietCheckedAt, jobID)
		}
	}
	if len(cursor.QuietCheckedAt) == 0 {
		cursor.QuietCheckedAt = nil
	}

	if len(cursor.QueuedNotified) > 0 {
		kept := cursor.QueuedNotified[:0]
		for _, jobID := range cursor.QueuedNotified {
			record, exists, err := lookup(jobID)
			if err != nil {
				kept = append(kept, jobID)
				continue
			}
			if exists && projectedState(record) == protocol.PublicStateQueued {
				kept = append(kept, jobID)
			}
		}
		if len(kept) == 0 {
			cursor.QueuedNotified = nil
		} else {
			cursor.QueuedNotified = kept
		}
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

func pruneQueuedNotifiedInPlace(candidates []waitCandidate, cursor *jobWaitCursor) {
	if len(cursor.QueuedNotified) == 0 {
		return
	}
	byID := make(map[string]protocol.PublicState, len(candidates))
	for _, candidate := range candidates {
		byID[candidate.record.JobID] = projectedState(candidate.record)
	}
	kept := cursor.QueuedNotified[:0]
	for _, jobID := range cursor.QueuedNotified {
		if state, ok := byID[jobID]; ok && state != protocol.PublicStateQueued {
			continue
		}
		kept = append(kept, jobID)
	}
	if len(kept) == 0 {
		cursor.QueuedNotified = nil
	} else {
		cursor.QueuedNotified = kept
	}
}
