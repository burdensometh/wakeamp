package state

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

type recordingApplier struct {
	declared []recordedRotation
	revoked  []recordedRotation
}

type recordedRotation struct {
	from, to packet.Identity
	gen      uint64
	reason   string
}

func (r *recordingApplier) ApplyRotation(from, to packet.Identity, gen uint64, reason string) {
	r.declared = append(r.declared, recordedRotation{from, to, gen, reason})
}
func (r *recordingApplier) RevokeRotation(from, to packet.Identity, gen uint64, reason string) {
	r.revoked = append(r.revoked, recordedRotation{from, to, gen, reason})
}

func TestRotationBatchJournalAndReplay(t *testing.T) {
	dir := t.TempDir()
	applier := &recordingApplier{}
	store, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	store.SetRotationApplier(applier)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	from := packet.Identity{Subtype: 7, Value: "old-b"}
	to := packet.Identity{Subtype: 7, Value: "b"}

	// A neighbor observation first, so the table has a real generation.
	a := observation("a", "eth1", "b", "eth9", 1, at)
	if _, err := store.Commit(table, Batch{ID: "obs-1", CommittedAt: at, Events: []Event{{Kind: Observe, Observation: &a, At: at}}}); err != nil {
		t.Fatal(err)
	}
	// Rotation-only batch leaves the neighbor table generation unchanged but
	// must still journal and notify the applier.
	rotEvent := Event{Kind: ChassisRotation, From: from, To: to, Reason: "rebadge", At: at}
	snap, err := store.Commit(table, Batch{ID: "rot-1", CommittedAt: at, Events: []Event{rotEvent}})
	if err != nil {
		t.Fatal(err)
	}
	if len(applier.declared) != 1 {
		t.Fatalf("expected one declaration, got %#v", applier.declared)
	}
	// Effective generation defaults to the batch's resulting table generation.
	if applier.declared[0].gen != snap.Generation {
		t.Fatalf("effective gen %d != table gen %d", applier.declared[0].gen, snap.Generation)
	}

	// Revocation.
	revokeEvent := Event{Kind: ChassisRotationRevoke, From: from, To: to, Reason: "wrong", At: at}
	if _, err := store.Commit(table, Batch{ID: "rot-revoke-1", CommittedAt: at, Events: []Event{revokeEvent}}); err != nil {
		t.Fatal(err)
	}
	if len(applier.revoked) != 1 {
		t.Fatalf("expected one revocation, got %#v", applier.revoked)
	}

	// Reopen and recover: the registry applier must receive both events again.
	replay := &recordingApplier{}
	store2, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	store2.SetRotationApplier(replay)
	fresh := neighbor.NewTable()
	if _, err := store2.Recover(fresh, at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if len(replay.declared) != 1 || len(replay.revoked) != 1 {
		t.Fatalf("rotation events not replayed: %#v", replay)
	}
	if replay.declared[0].gen != applier.declared[0].gen {
		t.Fatalf("effective generation changed across restart: %d vs %d", replay.declared[0].gen, applier.declared[0].gen)
	}
}

func TestRotationEventValidation(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	bad := Event{Kind: ChassisRotation, From: packet.Identity{Subtype: 0, Value: ""}, To: packet.Identity{Subtype: 7, Value: "b"}, At: at}
	if _, err := store.Commit(table, Batch{ID: "bad-rot", CommittedAt: at, Events: []Event{bad}}); err == nil {
		t.Fatal("expected invalid rotation event to be rejected")
	}
	same := Event{Kind: ChassisRotation, From: packet.Identity{Subtype: 7, Value: "x"}, To: packet.Identity{Subtype: 7, Value: "x"}, At: at}
	if _, err := store.Commit(table, Batch{ID: "same-rot", CommittedAt: at, Events: []Event{same}}); err == nil {
		t.Fatal("expected from==to rotation to be rejected")
	}
}
