package state

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
	"wakeamp/neighbor"
)

const (
	legacyJournalName  = "events-v2.jsonl"
	journalName        = "events-v3.jsonl"
	legacySnapshotName = "snapshot-v2.json"
	snapshotName       = "snapshot-v3.json"
)

type Store struct {
	mu             sync.Mutex
	dir            string
	legacyJournal  string
	journal        string
	legacySnapshot string
	snapshot       string
	hooks          Hooks
	ledger         map[string]CommittedBatch
}

func Open(dir string, hooks Hooks) (*Store, error) {
	if hooks == nil {
		hooks = NopHooks{}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{
		dir:            dir,
		legacyJournal:  filepath.Join(dir, legacyJournalName),
		journal:        filepath.Join(dir, journalName),
		legacySnapshot: filepath.Join(dir, legacySnapshotName),
		snapshot:       filepath.Join(dir, snapshotName),
		hooks:          hooks,
		ledger:         map[string]CommittedBatch{},
	}, nil
}

func checksumBatch(b Batch) (string, []byte, error) {
	raw, err := json.Marshal(b)
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), raw, nil
}

// contentDigest is the v3 checksum and the idempotency identity: a digest of
// the batch id and its events only. Server-assigned commit timestamps and
// generation bookkeeping are excluded so an identical retry is recognized as
// the same content no matter when or where it is stamped.
func contentDigest(b Batch) (string, error) {
	raw, err := json.Marshal(struct {
		ID     string  `json:"id"`
		Events []Event `json:"events"`
	}{ID: b.ID, Events: b.Events})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func applyEvent(t *neighbor.Table, e Event) error {
	switch e.Kind {
	case Observe:
		if e.Observation == nil {
			return errors.New("observe event missing observation")
		}
		_, err := t.Apply(*e.Observation)
		if errors.Is(err, neighbor.ErrStaleSequence) {
			return nil
		}
		return err
	case Withdraw:
		_, err := t.Withdraw(e.Agent, e.LocalPort, e.Reason, e.Sequence, e.At)
		if errors.Is(err, neighbor.ErrStaleSequence) {
			return nil
		}
		return err
	default:
		return fmt.Errorf("unknown event kind %q", e.Kind)
	}
}

func applyBatch(base neighbor.Snapshot, b Batch) (neighbor.Snapshot, error) {
	staged := neighbor.NewTable()
	if err := staged.Restore(base); err != nil {
		return neighbor.Snapshot{}, err
	}
	for _, e := range b.Events {
		if err := applyEvent(staged, e); err != nil {
			return neighbor.Snapshot{}, err
		}
	}
	return staged.Snapshot(b.CommittedAt), nil
}

// Commit durably applies a batch in two journal records: the batch body is
// appended and synced first, then a confirm marker is appended and synced,
// which is the commit point. A crash between the two leaves an unconfirmed
// body that recovery discards, so partial topology is never exposed.
// Retrying a committed batch id with identical content is a no-op that takes
// effect only once; the same id with different content is rejected.
func (s *Store) Commit(t *neighbor.Table, b Batch) (neighbor.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b.ID == "" {
		return neighbor.Snapshot{}, errors.New("batch id required")
	}
	if b.CommittedAt.IsZero() {
		b.CommittedAt = time.Now().UTC()
	}
	content, err := contentDigest(b)
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	if previous, ok := s.ledger[b.ID]; ok {
		if previous.Content != content {
			return neighbor.Snapshot{}, fmt.Errorf("batch %s reused with different content", b.ID)
		}
		return t.Snapshot(b.CommittedAt), nil
	}
	base := t.Snapshot(b.CommittedAt)
	b.PreviousGeneration = base.Generation
	next, err := applyBatch(base, b)
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	b.ResultGeneration = next.Generation
	if err := s.hooks.BeforeJournalAppend(b); err != nil {
		return neighbor.Snapshot{}, err
	}
	body, err := json.Marshal(record{Version: 3, Kind: recordBatch, Checksum: content, Batch: &b})
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	confirm, err := json.Marshal(record{Version: 3, Kind: recordConfirm, BatchID: b.ID, Checksum: content})
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	if err := appendLine(s.journal, body); err != nil {
		return neighbor.Snapshot{}, err
	}
	if err := appendLine(s.journal, confirm); err != nil {
		return neighbor.Snapshot{}, err
	}
	if err := s.hooks.AfterJournalSync(b); err != nil {
		return neighbor.Snapshot{}, err
	}
	if err := t.Restore(next); err != nil {
		return neighbor.Snapshot{}, err
	}
	s.ledger[b.ID] = CommittedBatch{ID: b.ID, Checksum: content, Content: content, CommittedAt: b.CommittedAt, ResultGeneration: b.ResultGeneration, Source: SourceV3}
	return next, nil
}

// appendLine appends one newline-terminated record and fsyncs it. Any
// unterminated tail left by an interrupted write is trimmed first, because a
// partial line can never be completed and would otherwise hide every later
// record from recovery.
func appendLine(path string, line []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		f.Close()
		return err
	}
	if size > 0 {
		keep, err := terminatedPrefix(f, size)
		if err != nil {
			f.Close()
			return err
		}
		if keep < size {
			if err := f.Truncate(keep); err != nil {
				f.Close()
				return err
			}
		}
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// terminatedPrefix returns the length of the newline-terminated prefix of f.
func terminatedPrefix(f *os.File, size int64) (int64, error) {
	const chunk = 1 << 16
	buf := make([]byte, chunk)
	end := size
	for end > 0 {
		n := int64(chunk)
		if end < n {
			n = end
		}
		start := end - n
		if _, err := f.ReadAt(buf[:n], start); err != nil {
			return 0, err
		}
		if i := bytes.LastIndexByte(buf[:n], '\n'); i >= 0 {
			return start + int64(i) + 1, nil
		}
		end = start
	}
	return 0, nil
}

// SaveSnapshot writes an atomic v3 snapshot: neighbor state plus the
// committed-batch ledger.
func (s *Store) SaveSnapshot(t *neighbor.Table, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveSnapshotLocked(t, at)
}

func (s *Store) saveSnapshotLocked(t *neighbor.Table, at time.Time) error {
	doc := snapshotFile{
		Version:  3,
		Snapshot: t.Snapshot(at),
		Batches:  s.ledgerLocked(),
		SavedAt:  at.UTC(),
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := s.hooks.BeforeSnapshotReplace(); err != nil {
		return err
	}
	tmp := s.snapshot + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	return os.Rename(tmp, s.snapshot)
}

func (s *Store) ledgerLocked() []CommittedBatch {
	out := make([]CommittedBatch, 0, len(s.ledger))
	for _, e := range s.ledger {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Compact writes a v3 snapshot (state plus committed-batch ledger) and then
// rotates the v3 journal to empty. The legacy v2 journal is left untouched;
// its batches are recorded in the ledger, so replay skips them and their ids
// and checksums stay traceable through BatchStatus.
func (s *Store) Compact(t *neighbor.Table, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.saveSnapshotLocked(t, at); err != nil {
		return err
	}
	tmp := s.journal + ".tmp"
	if err := os.WriteFile(tmp, nil, 0o644); err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	return os.Rename(tmp, s.journal)
}

// BatchStatus reports whether a batch identifier has been committed, from
// the in-memory ledger (snapshot + replayed journals + live commits).
func (s *Store) BatchStatus(id string) BatchStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	status := BatchStatus{ID: id}
	if e, ok := s.ledger[id]; ok {
		status.Committed = true
		status.Checksum = e.Checksum
		status.Content = e.Content
		status.CommittedAt = e.CommittedAt
		status.ResultGeneration = e.ResultGeneration
		status.Source = e.Source
	}
	return status
}

func (s *Store) Recover(t *neighbor.Table, at time.Time) (Recovery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	receipt := Recovery{}
	if err := s.loadSnapshotLocked(t, &receipt); err != nil {
		return receipt, err
	}
	if err := s.replayLegacyLocked(t, at, &receipt); err != nil {
		return receipt, err
	}
	if err := s.replayV3Locked(t, at, &receipt); err != nil {
		return receipt, err
	}
	receipt.Generation = t.Generation()
	receipt.LedgerBatches = len(s.ledger)
	return receipt, nil
}

func (s *Store) loadSnapshotLocked(t *neighbor.Table, receipt *Recovery) error {
	if raw, err := os.ReadFile(s.snapshot); err == nil {
		var doc snapshotFile
		if err := json.Unmarshal(raw, &doc); err != nil {
			return err
		}
		if doc.Version != 3 {
			return fmt.Errorf("unsupported snapshot version %d", doc.Version)
		}
		if err := t.Restore(doc.Snapshot); err != nil {
			return err
		}
		for _, e := range doc.Batches {
			s.ledger[e.ID] = e
		}
		receipt.SnapshotLoaded = true
		receipt.SnapshotGeneration = doc.Snapshot.Generation
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if raw, err := os.ReadFile(s.legacySnapshot); err == nil {
		var snap neighbor.Snapshot
		if err := json.Unmarshal(raw, &snap); err != nil {
			return err
		}
		if err := t.Restore(snap); err != nil {
			return err
		}
		receipt.SnapshotLoaded = true
		receipt.SnapshotGeneration = snap.Generation
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// replayLegacyLocked replays the v2 journal. Every valid v2 row was committed
// under v2 semantics, so it is applied (unless the ledger already knows it)
// and recorded in the ledger with its original checksum.
func (s *Store) replayLegacyLocked(t *neighbor.Table, at time.Time, receipt *Recovery) error {
	raw, err := os.ReadFile(s.legacyJournal)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	reader := bufio.NewReader(bytes.NewReader(raw))
	var consumed int64
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && readErr == io.EOF {
			return nil
		}
		if readErr == io.EOF {
			receipt.IgnoredTailBytes += int64(len(line))
			return nil
		}
		consumed += int64(len(line))
		var rec record
		if err := json.Unmarshal(bytes.TrimSpace(line), &rec); err != nil {
			receipt.IgnoredTailBytes += int64(len(raw)) - consumed + int64(len(line))
			return nil
		}
		if rec.Version != 2 || rec.Batch == nil {
			receipt.IgnoredTailBytes += int64(len(raw)) - consumed + int64(len(line))
			return nil
		}
		sum, _, err := checksumBatch(*rec.Batch)
		if err != nil || sum != rec.Checksum {
			receipt.IgnoredTailBytes += int64(len(raw)) - consumed + int64(len(line))
			return nil
		}
		content, err := contentDigest(*rec.Batch)
		if err != nil {
			return err
		}
		if old, ok := s.ledger[rec.Batch.ID]; ok {
			if old.Content != content {
				return fmt.Errorf("batch checksum conflict %s", rec.Batch.ID)
			}
			continue
		}
		base := t.Snapshot(at)
		next, err := applyBatch(base, *rec.Batch)
		if err != nil {
			return fmt.Errorf("replay batch %s: %w", rec.Batch.ID, err)
		}
		if err := t.Restore(next); err != nil {
			return err
		}
		s.ledger[rec.Batch.ID] = CommittedBatch{ID: rec.Batch.ID, Checksum: sum, Content: content, CommittedAt: rec.Batch.CommittedAt, ResultGeneration: rec.Batch.ResultGeneration, Source: SourceLegacyV2}
		receipt.BatchesApplied++
		receipt.EventsApplied += len(rec.Batch.Events)
	}
}

// replayV3Locked replays the two-phase v3 journal. Batch bodies stay pending
// until a confirm record with the same id and checksum arrives; pending
// bodies left at the end and confirm records with no matching body are
// discarded without touching the table.
func (s *Store) replayV3Locked(t *neighbor.Table, at time.Time, receipt *Recovery) error {
	raw, err := os.ReadFile(s.journal)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	reader := bufio.NewReader(bytes.NewReader(raw))
	var consumed int64
	pending := map[string]record{}
loop:
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && readErr == io.EOF {
			break
		}
		if readErr == io.EOF {
			receipt.IgnoredTailBytes += int64(len(line))
			break
		}
		consumed += int64(len(line))
		var rec record
		if err := json.Unmarshal(bytes.TrimSpace(line), &rec); err != nil {
			receipt.IgnoredTailBytes += int64(len(raw)) - consumed + int64(len(line))
			break
		}
		if rec.Version != 3 {
			receipt.IgnoredTailBytes += int64(len(raw)) - consumed + int64(len(line))
			break
		}
		switch rec.Kind {
		case recordBatch:
			if rec.Batch == nil {
				receipt.IgnoredTailBytes += int64(len(raw)) - consumed + int64(len(line))
				break loop
			}
			sum, err := contentDigest(*rec.Batch)
			if err != nil || sum != rec.Checksum {
				receipt.IgnoredTailBytes += int64(len(raw)) - consumed + int64(len(line))
				break loop
			}
			if _, ok := s.ledger[rec.Batch.ID]; ok {
				// Already committed: the body is a duplicate. If its
				// content conflicts, a later confirm for it is rejected
				// against the ledger below.
				continue
			}
			// Last write wins among unconfirmed bodies; only confirmed
			// content ever takes effect.
			pending[rec.Batch.ID] = rec
		case recordConfirm:
			body, ok := pending[rec.BatchID]
			if !ok {
				if old, committed := s.ledger[rec.BatchID]; committed {
					if old.Content != rec.Checksum {
						return fmt.Errorf("batch %s confirmed with conflicting content", rec.BatchID)
					}
					continue // duplicate confirm of an already committed batch
				}
				receipt.OrphanConfirms++
				continue
			}
			if body.Checksum != rec.Checksum {
				// The confirm matches neither the pending body nor the
				// ledger; the body stays pending for a confirm that does
				// match it, and nothing is exposed.
				receipt.OrphanConfirms++
				continue
			}
			delete(pending, rec.BatchID)
			base := t.Snapshot(at)
			next, err := applyBatch(base, *body.Batch)
			if err != nil {
				return fmt.Errorf("replay batch %s: %w", body.Batch.ID, err)
			}
			if err := t.Restore(next); err != nil {
				return err
			}
			s.ledger[body.Batch.ID] = CommittedBatch{ID: body.Batch.ID, Checksum: body.Checksum, Content: body.Checksum, CommittedAt: body.Batch.CommittedAt, ResultGeneration: body.Batch.ResultGeneration, Source: SourceV3}
			receipt.BatchesApplied++
			receipt.EventsApplied += len(body.Batch.Events)
		default:
			// Unknown record kinds are skipped rather than fatal.
			continue
		}
	}
	receipt.UnconfirmedBatches += len(pending)
	return nil
}

func (s *Store) Directory() string { return s.dir }

// JournalPath returns the current (v3) journal path.
func (s *Store) JournalPath() string { return s.journal }

// LegacyJournalPath returns the read-only v2 journal path.
func (s *Store) LegacyJournalPath() string { return s.legacyJournal }
