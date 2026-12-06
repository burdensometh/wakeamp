package state

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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
	Source             string    `json:"source"`
	// Committed is true for every valid v2 row, and for a v3 body only once
	// a confirm record with the same id and checksum follows it.
	Committed bool `json:"committed"`
}

type JournalReport struct {
	Path               string         `json:"path"`
	Bytes              int64          `json:"bytes"`
	ValidBytes         int64          `json:"valid_bytes"`
	TrailingBytes      int64          `json:"trailing_bytes"`
	Batches            []BatchSummary `json:"batches"`
	UniqueBatches      int            `json:"unique_batches"`
	DuplicateBatches   int            `json:"duplicate_batches"`
	UnconfirmedBatches int            `json:"unconfirmed_batches,omitempty"`
	OrphanConfirms     int            `json:"orphan_confirms,omitempty"`
	ChecksumErrors     []string       `json:"checksum_errors,omitempty"`
	GenerationGaps     []string       `json:"generation_gaps,omitempty"`
}

// InspectJournal parses one journal file, accepting both v2 envelopes and
// v3 two-phase records. v2 rows are reported as committed batches with their
// original checksums; v3 bodies are reported committed only when a matching
// confirm record appears later in the file.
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
	// pending maps a batch id to the index of its latest unconfirmed body,
	// mirroring recovery's last-write-wins rule for superseded bodies.
	pending := map[string]int{}
	seen := map[string]string{}
	var offset int64
	var previousResult *uint64
	track := func(summary BatchSummary) {
		if old, ok := seen[summary.ID]; ok {
			report.DuplicateBatches++
			if old != summary.Checksum {
				report.ChecksumErrors = append(report.ChecksumErrors,
					fmt.Sprintf("batch %s has conflicting checksums", summary.ID),
				)
			}
		} else {
			seen[summary.ID] = summary.Checksum
		}
		if previousResult != nil && summary.PreviousGeneration != *previousResult {
			report.GenerationGaps = append(report.GenerationGaps,
				fmt.Sprintf("batch %s starts at %d after %d",
					summary.ID,
					summary.PreviousGeneration,
					*previousResult,
				),
			)
		}
		result := summary.ResultGeneration
		previousResult = &result
	}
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
		var rec record
		if err := json.Unmarshal(bytes.TrimSpace(line), &rec); err != nil {
			report.TrailingBytes = int64(len(raw)) - start
			break
		}
		switch {
		case rec.Version == 2:
			if rec.Batch == nil {
				report.ChecksumErrors = append(report.ChecksumErrors, fmt.Sprintf("offset %d missing batch", start))
				continue
			}
			sum, _, err := checksumBatch(*rec.Batch)
			if err != nil || sum != rec.Checksum {
				report.ChecksumErrors = append(report.ChecksumErrors,
					fmt.Sprintf("offset %d batch %s", start, rec.Batch.ID),
				)
				continue
			}
			summary := BatchSummary{
				ID:                 rec.Batch.ID,
				Events:             len(rec.Batch.Events),
				CommittedAt:        rec.Batch.CommittedAt,
				PreviousGeneration: rec.Batch.PreviousGeneration,
				ResultGeneration:   rec.Batch.ResultGeneration,
				Checksum:           rec.Checksum,
				Offset:             start,
				Length:             int64(len(line)),
				Source:             SourceLegacyV2,
				Committed:          true,
			}
			report.Batches = append(report.Batches, summary)
			track(summary)
			report.ValidBytes = offset
		case rec.Version == 3 && rec.Kind == recordBatch:
			if rec.Batch == nil {
				report.ChecksumErrors = append(report.ChecksumErrors, fmt.Sprintf("offset %d missing batch", start))
				continue
			}
			sum, err := contentDigest(*rec.Batch)
			if err != nil || sum != rec.Checksum {
				report.ChecksumErrors = append(report.ChecksumErrors,
					fmt.Sprintf("offset %d batch %s", start, rec.Batch.ID),
				)
				continue
			}
			summary := BatchSummary{
				ID:                 rec.Batch.ID,
				Events:             len(rec.Batch.Events),
				CommittedAt:        rec.Batch.CommittedAt,
				PreviousGeneration: rec.Batch.PreviousGeneration,
				ResultGeneration:   rec.Batch.ResultGeneration,
				Checksum:           rec.Checksum,
				Offset:             start,
				Length:             int64(len(line)),
				Source:             SourceV3,
				Committed:          false,
			}
			if committed, ok := seen[rec.Batch.ID]; ok {
				// The batch already committed earlier in this file, so the
				// body is inert, exactly as recovery skips it.
				summary.Committed = committed == sum
				report.Batches = append(report.Batches, summary)
				if summary.Committed {
					report.DuplicateBatches++
				} else {
					report.ChecksumErrors = append(report.ChecksumErrors,
						fmt.Sprintf("batch %s has conflicting checksums", rec.Batch.ID),
					)
				}
				report.ValidBytes = offset
				continue
			}
			report.Batches = append(report.Batches, summary)
			pending[rec.Batch.ID] = len(report.Batches) - 1
			report.ValidBytes = offset
		case rec.Version == 3 && rec.Kind == recordConfirm:
			matched := false
			if index, ok := pending[rec.BatchID]; ok && report.Batches[index].Checksum == rec.Checksum {
				report.Batches[index].Committed = true
				track(report.Batches[index])
				delete(pending, rec.BatchID)
				matched = true
			}
			if !matched {
				// A confirm for a batch already committed earlier in this
				// file is a harmless duplicate; anything else is an orphan
				// with no body to expose.
				if _, ok := seen[rec.BatchID]; !ok {
					report.OrphanConfirms++
				}
			}
			report.ValidBytes = offset
		default:
			report.ChecksumErrors = append(report.ChecksumErrors, fmt.Sprintf("offset %d unsupported record", start))
			continue
		}
	}
	for range pending {
		report.UnconfirmedBatches++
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

// Receipts lists one receipt per committed batch. Unconfirmed v3 bodies
// never produce receipts.
func (r JournalReport) Receipts() []Receipt {
	seen := map[string]struct{}{}
	var out []Receipt
	for _, batch := range r.Batches {
		if !batch.Committed {
			continue
		}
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

// Inspect merges the legacy v2 journal and the current v3 journal into one
// report, oldest file first so committed batches appear in commit order.
func (s *Store) Inspect() (JournalReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	merged := JournalReport{Path: s.dir}
	seen := map[string]string{}
	var previousResult *uint64
	for _, path := range []string{s.legacyJournal, s.journal} {
		rep, err := InspectJournal(path)
		if err != nil {
			return merged, err
		}
		merged.Bytes += rep.Bytes
		merged.ValidBytes += rep.ValidBytes
		merged.TrailingBytes += rep.TrailingBytes
		merged.UnconfirmedBatches += rep.UnconfirmedBatches
		merged.OrphanConfirms += rep.OrphanConfirms
		for _, e := range rep.ChecksumErrors {
			merged.ChecksumErrors = append(merged.ChecksumErrors, filepath.Base(path)+": "+e)
		}
		for _, b := range rep.Batches {
			merged.Batches = append(merged.Batches, b)
			if !b.Committed {
				continue
			}
			if old, ok := seen[b.ID]; ok {
				merged.DuplicateBatches++
				if old != b.Checksum {
					merged.ChecksumErrors = append(merged.ChecksumErrors,
						fmt.Sprintf("batch %s has conflicting checksums", b.ID),
					)
				}
			} else {
				seen[b.ID] = b.Checksum
			}
			if previousResult != nil && b.PreviousGeneration != *previousResult {
				merged.GenerationGaps = append(merged.GenerationGaps,
					fmt.Sprintf("batch %s starts at %d after %d",
						b.ID,
						b.PreviousGeneration,
						*previousResult,
					),
				)
			}
			result := b.ResultGeneration
			previousResult = &result
		}
	}
	merged.UniqueBatches = len(seen)
	return merged, nil
}
