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
	"sync"
	"time"
	"wakeamp/neighbor"
)

type Store struct {
	mu       sync.Mutex
	dir      string
	journal  string
	snapshot string
	hooks    Hooks
	seen     map[string]string
}

func Open(dir string, hooks Hooks) (*Store, error) {
	if hooks == nil {
		hooks = NopHooks{}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{dir: dir, journal: filepath.Join(dir, "events-v2.jsonl"), snapshot: filepath.Join(dir, "snapshot-v2.json"), hooks: hooks, seen: map[string]string{}}, nil
}

func checksumBatch(b Batch) (string, []byte, error) {
	raw, err := json.Marshal(b)
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), raw, nil
}

func eventIdentity(e Event) string {
	raw, _ := json.Marshal(e)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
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

// applyBatch stages the batch on a scratch table. It returns the resulting
// snapshot plus the effective change records, whose generations run
// contiguously from base.Generation+1; callers can therefore prove nothing
// was skipped and use them for incremental derivation.
func applyBatch(base neighbor.Snapshot, b Batch) (neighbor.Snapshot, []neighbor.Change, error) {
	staged := neighbor.NewTable()
	if err := staged.Restore(base); err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	for _, e := range b.Events {
		if err := applyEvent(staged, e); err != nil {
			return neighbor.Snapshot{}, nil, err
		}
	}
	return staged.Snapshot(b.CommittedAt), staged.ChangesAfter(base.Generation), nil
}

// Commit appends the batch to the journal and restores the table to the
// result. Alongside the new snapshot it returns the batch's effective change
// records. A duplicate batch ID is idempotent: it returns the unchanged base
// snapshot with no changes.
func (s *Store) Commit(t *neighbor.Table, b Batch) (neighbor.Snapshot, []neighbor.Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b.ID == "" {
		return neighbor.Snapshot{}, nil, errors.New("batch id required")
	}
	if b.CommittedAt.IsZero() {
		b.CommittedAt = time.Now().UTC()
	}
	base := t.Snapshot(b.CommittedAt)
	b.PreviousGeneration = base.Generation
	next, changes, err := applyBatch(base, b)
	if err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	b.ResultGeneration = next.Generation
	sum, _, err := checksumBatch(b)
	if err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	if previous, ok := s.seen[b.ID]; ok {
		if previous != sum {
			return neighbor.Snapshot{}, nil, fmt.Errorf("batch %s reused with different content", b.ID)
		}
		return base, nil, nil
	}
	if err := s.hooks.BeforeJournalAppend(b); err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	env := envelope{Version: 2, Checksum: sum, Batch: b}
	line, err := json.Marshal(env)
	if err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	line = append(line, '\n')
	f, err := os.OpenFile(s.journal, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	_, writeErr := f.Write(line)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		return neighbor.Snapshot{}, nil, writeErr
	}
	if syncErr != nil {
		return neighbor.Snapshot{}, nil, syncErr
	}
	if closeErr != nil {
		return neighbor.Snapshot{}, nil, closeErr
	}
	if err := s.hooks.AfterJournalSync(b); err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	if err := t.Restore(next); err != nil {
		return neighbor.Snapshot{}, nil, err
	}
	s.seen[b.ID] = sum
	return next, changes, nil
}

func (s *Store) SaveSnapshot(t *neighbor.Table, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := t.Snapshot(at)
	raw, err := json.MarshalIndent(snap, "", "  ")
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

func (s *Store) Recover(t *neighbor.Table, at time.Time) (Recovery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	receipt := Recovery{}
	if raw, err := os.ReadFile(s.snapshot); err == nil {
		var snap neighbor.Snapshot
		if err := json.Unmarshal(raw, &snap); err != nil {
			return receipt, err
		}
		if err := t.Restore(snap); err != nil {
			return receipt, err
		}
		receipt.SnapshotLoaded = true
		receipt.SnapshotGeneration = snap.Generation
	} else if !errors.Is(err, os.ErrNotExist) {
		return receipt, err
	}
	raw, err := os.ReadFile(s.journal)
	if errors.Is(err, os.ErrNotExist) {
		receipt.Generation = t.Generation()
		return receipt, nil
	}
	if err != nil {
		return receipt, err
	}
	reader := bufio.NewReader(bytes.NewReader(raw))
	var consumed int64
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && readErr == io.EOF {
			break
		}
		if readErr == io.EOF {
			receipt.IgnoredTailBytes = int64(len(line))
			break
		}
		consumed += int64(len(line))
		var env envelope
		if err := json.Unmarshal(bytes.TrimSpace(line), &env); err != nil {
			receipt.IgnoredTailBytes = int64(len(raw)) - consumed + int64(len(line))
			break
		}
		sum, _, err := checksumBatch(env.Batch)
		if err != nil || env.Version != 2 || sum != env.Checksum {
			receipt.IgnoredTailBytes = int64(len(raw)) - consumed + int64(len(line))
			break
		}
		if old, ok := s.seen[env.Batch.ID]; ok {
			if old != sum {
				return receipt, fmt.Errorf("batch checksum conflict %s", env.Batch.ID)
			}
			continue
		}
		base := t.Snapshot(at)
		next, _, err := applyBatch(base, env.Batch)
		if err != nil {
			return receipt, fmt.Errorf("replay batch %s: %w", env.Batch.ID, err)
		}
		if err := t.Restore(next); err != nil {
			return receipt, err
		}
		s.seen[env.Batch.ID] = sum
		receipt.BatchesApplied++
		receipt.EventsApplied += len(env.Batch.Events)
	}
	receipt.Generation = t.Generation()
	return receipt, nil
}

func (s *Store) Directory() string   { return s.dir }
func (s *Store) JournalPath() string { return s.journal }
