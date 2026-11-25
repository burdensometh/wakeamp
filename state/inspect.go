package state

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"time"
)

type BatchSummary struct {
	ID                 string    `json:"id"`
	Events             int       `json:"events"`
	CommittedAt        time.Time `json:"committed_at"`
	PreviousGeneration uint64    `json:"previous_generation"`
	ResultGeneration   uint64    `json:"result_generation"`
	Checksum           string    `json:"checksum"`
	Offset             int64     `json:"offset"`
	Length             int64     `json:"length"`
}

type JournalReport struct {
	Path             string         `json:"path"`
	Bytes            int64          `json:"bytes"`
	ValidBytes       int64          `json:"valid_bytes"`
	TrailingBytes    int64          `json:"trailing_bytes"`
	Batches          []BatchSummary `json:"batches"`
	UniqueBatches    int            `json:"unique_batches"`
	DuplicateBatches int            `json:"duplicate_batches"`
	ChecksumErrors   []string       `json:"checksum_errors,omitempty"`
	GenerationGaps   []string       `json:"generation_gaps,omitempty"`
}

func InspectJournal(path string) (JournalReport, error) {
	report := JournalReport{Path: path}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return report, nil
	}
	if err != nil {
		return report, err
	}
	report.Bytes = int64(len(raw))
	reader := bufio.NewReader(bytes.NewReader(raw))
	seen := map[string]string{}
	var offset int64
	var previousResult *uint64
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && readErr == io.EOF {
			break
		}
		if readErr == io.EOF {
			report.TrailingBytes = int64(len(line))
			break
		}
		start := offset
		offset += int64(len(line))
		var env envelope
		if err := json.Unmarshal(bytes.TrimSpace(line), &env); err != nil {
			report.TrailingBytes = int64(len(raw)) - start
			break
		}
		sum, _, err := checksumBatch(env.Batch)
		if err != nil || env.Version != 2 || sum != env.Checksum {
			report.ChecksumErrors = append(report.ChecksumErrors,
				fmt.Sprintf("offset %d batch %s", start, env.Batch.ID),
			)
			continue
		}
		summary := BatchSummary{
			ID:                 env.Batch.ID,
			Events:             len(env.Batch.Events),
			CommittedAt:        env.Batch.CommittedAt,
			PreviousGeneration: env.Batch.PreviousGeneration,
			ResultGeneration:   env.Batch.ResultGeneration,
			Checksum:           env.Checksum,
			Offset:             start,
			Length:             int64(len(line)),
		}
		report.Batches = append(report.Batches, summary)
		if old, ok := seen[env.Batch.ID]; ok {
			report.DuplicateBatches++
			if old != env.Checksum {
				report.ChecksumErrors = append(report.ChecksumErrors,
					fmt.Sprintf("batch %s has conflicting checksums", env.Batch.ID),
				)
			}
		} else {
			seen[env.Batch.ID] = env.Checksum
		}
		if previousResult != nil && env.Batch.PreviousGeneration != *previousResult {
			report.GenerationGaps = append(report.GenerationGaps,
				fmt.Sprintf("batch %s starts at %d after %d",
					env.Batch.ID,
					env.Batch.PreviousGeneration,
					*previousResult,
				),
			)
		}
		result := env.Batch.ResultGeneration
		previousResult = &result
		report.ValidBytes = offset
	}
	report.UniqueBatches = len(seen)
	return report, nil
}

type Receipt struct {
	BatchID          string    `json:"batch_id"`
	Checksum         string    `json:"checksum"`
	CommittedAt      time.Time `json:"committed_at"`
	ResultGeneration uint64    `json:"result_generation"`
}

func (r JournalReport) Receipts() []Receipt {
	seen := map[string]struct{}{}
	var out []Receipt
	for _, batch := range r.Batches {
		key := batch.ID + "\x00" + batch.Checksum
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, Receipt{
			BatchID:          batch.ID,
			Checksum:         batch.Checksum,
			CommittedAt:      batch.CommittedAt,
			ResultGeneration: batch.ResultGeneration,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ResultGeneration != out[j].ResultGeneration {
			return out[i].ResultGeneration < out[j].ResultGeneration
		}
		return out[i].BatchID < out[j].BatchID
	})
	return out
}

func (s *Store) Inspect() (JournalReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return InspectJournal(s.journal)
}
