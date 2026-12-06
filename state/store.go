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
	"wakeamp/packet"
)

type Store struct {
	mu       sync.Mutex
	dir      string
	journal  string
	snapshot string
	hooks    Hooks
	seen     map[string]string
	// rotations receives every durable chassis-rotation declaration/revocation.
	// It is applied only after the batch passes validation and is journaled, so a
	// rotation can never diverge from the generation it was committed at.
	rotations RotationApplier
}

// RotationApplier is the sink for durable chassis alias rotation events. The
// topology registry implements it; the state package must not import topology,
// so the contract is expressed in packet-level terms.
type RotationApplier interface {
	ApplyRotation(from, to packet.Identity, effectiveGeneration uint64, reason string)
	RevokeRotation(from, to packet.Identity, atGeneration uint64, reason string)
}

func (s *Store) SetRotationApplier(applier RotationApplier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rotations = applier
}

// applyRotationEvent records a rotation event against the applier. The service
// stamps a zero effective generation with the commit's table generation before
// journaling, so replay after a restart applies each mapping at the identical
// generation.
func (s *Store) applyRotationEvent(e Event, resultGeneration uint64) {
	if s.rotations == nil {
		return
	}
	effective := e.EffectiveGeneration
	if effective == 0 {
		// Defensive fallback for journals written without an explicit generation.
		effective = resultGeneration
	}
	switch e.Kind {
	case ChassisRotation:
		s.rotations.ApplyRotation(e.From, e.To, effective, e.Reason)
	case ChassisRotationRevoke:
		s.rotations.RevokeRotation(e.From, e.To, effective, e.Reason)
	}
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
	case ChassisRotation, ChassisRotationRevoke:
		// Rotation events do not touch neighbor table state; they are applied to
		// the rotation registry at the durable boundary, not inside the table.
		return nil
	default:
		return fmt.Errorf("unknown event kind %q", e.Kind)
	}
}

func applyBatch(base neighbor.Snapshot, b Batch) (neighbor.Snapshot, error) {
	for _, e := range b.Events {
		if err := validateRotationEvent(e); err != nil {
			return neighbor.Snapshot{}, err
		}
	}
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

// validateRotationEvent checks the structural integrity of a chassis rotation
// event. Cross-declaration overlap rules live in topology and are enforced by
// the service before the batch is committed.
func validateRotationEvent(e Event) error {
	if e.Kind != ChassisRotation && e.Kind != ChassisRotationRevoke {
		return nil
	}
	if err := e.From.Validate(); err != nil {
		return fmt.Errorf("%s event: invalid from identity: %w", e.Kind, err)
	}
	if err := e.To.Validate(); err != nil {
		return fmt.Errorf("%s event: invalid to identity: %w", e.Kind, err)
	}
	if e.From.Canonical() == e.To.Canonical() {
		return fmt.Errorf("%s event: from and to must differ", e.Kind)
	}
	return nil
}

func (s *Store) Commit(t *neighbor.Table, b Batch) (neighbor.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b.ID == "" {
		return neighbor.Snapshot{}, errors.New("batch id required")
	}
	if b.CommittedAt.IsZero() {
		b.CommittedAt = time.Now().UTC()
	}
	base := t.Snapshot(b.CommittedAt)
	b.PreviousGeneration = base.Generation
	next, err := applyBatch(base, b)
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	b.ResultGeneration = next.Generation
	sum, _, err := checksumBatch(b)
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	if previous, ok := s.seen[b.ID]; ok {
		if previous != sum {
			return neighbor.Snapshot{}, fmt.Errorf("batch %s reused with different content", b.ID)
		}
		// A rotation-only batch leaves the neighbor table unchanged but must
		// still be applied to the rotation registry when replayed in-process.
		for _, e := range b.Events {
			if e.Kind == ChassisRotation || e.Kind == ChassisRotationRevoke {
				s.applyRotationEvent(e, next.Generation)
			}
		}
		return base, nil
	}
	if err := s.hooks.BeforeJournalAppend(b); err != nil {
		return neighbor.Snapshot{}, err
	}
	env := envelope{Version: 2, Checksum: sum, Batch: b}
	line, err := json.Marshal(env)
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	line = append(line, '\n')
	f, err := os.OpenFile(s.journal, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	_, writeErr := f.Write(line)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		return neighbor.Snapshot{}, writeErr
	}
	if syncErr != nil {
		return neighbor.Snapshot{}, syncErr
	}
	if closeErr != nil {
		return neighbor.Snapshot{}, closeErr
	}
	if err := s.hooks.AfterJournalSync(b); err != nil {
		return neighbor.Snapshot{}, err
	}
	if err := t.Restore(next); err != nil {
		return neighbor.Snapshot{}, err
	}
	for _, e := range b.Events {
		if e.Kind == ChassisRotation || e.Kind == ChassisRotationRevoke {
			s.applyRotationEvent(e, next.Generation)
		}
	}
	s.seen[b.ID] = sum
	return next, nil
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
		next, err := applyBatch(base, env.Batch)
		if err != nil {
			return receipt, fmt.Errorf("replay batch %s: %w", env.Batch.ID, err)
		}
		if err := t.Restore(next); err != nil {
			return receipt, err
		}
		// Replay durable rotation declarations so the registry ends in the same
		// state as before the restart, each bound to its journaled generation.
		for _, e := range env.Batch.Events {
			if e.Kind == ChassisRotation || e.Kind == ChassisRotationRevoke {
				s.applyRotationEvent(e, next.Generation)
			}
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
