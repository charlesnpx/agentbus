//go:build darwin || linux

package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/charlesnpx/agentbus/internal/jobstore"
	"github.com/charlesnpx/agentbus/internal/protocol"
)

const (
	lineageFilename      = "lineage.jsonl"
	lineageEventStarted  = "started"
	lineageEventTerminal = "terminal"
)

type lineageEvent struct {
	Event              string               `json:"event"`
	TS                 time.Time            `json:"ts"`
	JobID              string               `json:"jobId"`
	Backend            string               `json:"backend"`
	State              protocol.PublicState `json:"state"`
	CWD                string               `json:"cwd"`
	QueuedAt           time.Time            `json:"queuedAt"`
	StartedAt          *time.Time           `json:"startedAt,omitempty"`
	FinishedAt         *time.Time           `json:"finishedAt,omitempty"`
	ParentJobID        string               `json:"parentJobId,omitempty"`
	RootJobID          string               `json:"rootJobId,omitempty"`
	Origin             *protocol.JobOrigin  `json:"origin,omitempty"`
	ProviderSessionID  string               `json:"providerSessionId,omitempty"`
	ProviderSessionDir string               `json:"providerSessionDir,omitempty"`
}

func effectiveRootJobID(record jobstore.Record) string {
	if record.RootJobID != "" {
		return record.RootJobID
	}
	if record.ParentJobID == "" {
		return record.JobID
	}
	return ""
}

func projectedProviderSessionID(record jobstore.Record) string {
	if record.ProviderSessionID != "" {
		return record.ProviderSessionID
	}
	return record.BackendSessionID
}

func cloneJobOrigin(origin *protocol.JobOrigin) *protocol.JobOrigin {
	if origin == nil {
		return nil
	}
	copied := *origin
	return &copied
}

func validateOpaqueIdentity(field, value string) error {
	if value == "" || len(value) > 256 || !utf8.ValidString(value) {
		return fmt.Errorf("%s must be non-empty valid UTF-8 of at most 256 bytes", field)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%s contains whitespace or a control character", field)
		}
	}
	return nil
}

func validateJobOrigin(origin *protocol.JobOrigin) error {
	if origin == nil {
		return nil
	}
	if err := validateOpaqueIdentity("taskSpec.origin.harness", origin.Harness); err != nil {
		return err
	}
	if strings.TrimSpace(origin.SessionID) == "" || len(origin.SessionID) > 256 || !utf8.ValidString(origin.SessionID) {
		return errors.New("taskSpec.origin.sessionId must be non-empty valid UTF-8 of at most 256 bytes")
	}
	for _, r := range origin.SessionID {
		if unicode.IsControl(r) {
			return errors.New("taskSpec.origin.sessionId contains a control character")
		}
	}
	return nil
}

func lineageEventFromRecord(event string, record jobstore.Record, now time.Time) lineageEvent {
	return lineageEvent{
		Event:              event,
		TS:                 now.UTC(),
		JobID:              record.JobID,
		Backend:            record.Backend,
		State:              projectedState(record),
		CWD:                record.CWD,
		QueuedAt:           record.CreatedAt.UTC(),
		StartedAt:          record.StartedAt,
		FinishedAt:         record.FinishedAt,
		ParentJobID:        record.ParentJobID,
		RootJobID:          effectiveRootJobID(record),
		Origin:             cloneJobOrigin(record.Origin),
		ProviderSessionID:  projectedProviderSessionID(record),
		ProviderSessionDir: record.ProviderSessionDir,
	}
}

func (s *Server) appendLineageEvent(event string, record jobstore.Record) {
	if s == nil || strings.TrimSpace(s.stateRoot) == "" {
		return
	}
	encoded, err := json.Marshal(lineageEventFromRecord(event, record, time.Now().UTC()))
	if err != nil {
		log.Printf("agentbus service: encode lineage event for job %s: %v", record.JobID, err)
		return
	}
	line := append(encoded, '\n')
	path := filepath.Join(s.stateRoot, lineageFilename)

	s.lineageMu.Lock()
	defer s.lineageMu.Unlock()

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		log.Printf("agentbus service: open lineage log for job %s: %v", record.JobID, err)
		return
	}
	if _, writeErr := file.Write(line); writeErr != nil {
		log.Printf("agentbus service: write lineage log for job %s: %v", record.JobID, writeErr)
		_ = file.Close()
		return
	}
	if closeErr := file.Close(); closeErr != nil {
		log.Printf("agentbus service: close lineage log for job %s: %v", record.JobID, closeErr)
	}
}
