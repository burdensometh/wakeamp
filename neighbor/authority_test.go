package neighbor

import (
	"errors"
	"testing"
	"time"
	"wakeamp/packet"
)

func authorityObs(agent string, seq uint64, authority packet.Authority, at time.Time) packet.Observation {
	o := obs(seq, at)
	o.Agent = agent
	o.Authority = authority
	return o
}

// A mirror's high sequence must never advance the primary source's watermark,
// and a mirror's stale sequence must never block the primary's recovery.
func TestMirrorSequenceDoesNotBecomePrimaryWatermark(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := NewTable()
	if _, err := table.Apply(authorityObs("a", 5, packet.AuthorityPrimary, at)); err != nil {
		t.Fatal(err)
	}
	// The mirror reports a much larger sequence on the same switch port.
	if _, err := table.Apply(authorityObs("a-mirror", 900, packet.AuthorityMirror, at)); err != nil {
		t.Fatal(err)
	}
	// Primary resumes with sequence 6: below the mirror's 900 but above its own 5.
	if _, err := table.Apply(authorityObs("a", 6, packet.AuthorityPrimary, at.Add(time.Second))); err != nil {
		t.Fatalf("mirror watermark blocked primary recovery: %v", err)
	}
	snap := table.Snapshot(at.Add(2 * time.Second))
	primary, ok := snap.Find("a", "eth1")
	if !ok || primary.Observation.Sequence != 6 || !primary.IsPrimary() {
		t.Fatalf("primary not updated: %#v", primary)
	}
	mirror, ok := snap.Find("a-mirror", "eth1")
	if !ok || mirror.Observation.Sequence != 900 {
		t.Fatalf("mirror not retained: %#v", mirror)
	}
}

func TestMirrorStaleSequenceStaysWithMirror(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := NewTable()
	table.Apply(authorityObs("a-mirror", 10, packet.AuthorityMirror, at))
	// A lower mirror sequence is stale for the mirror...
	if _, err := table.Apply(authorityObs("a-mirror", 9, packet.AuthorityMirror, at.Add(time.Second))); !errors.Is(err, ErrStaleSequence) {
		t.Fatalf("expected mirror-local stale, got %v", err)
	}
	// ...but says nothing about the primary's watermark, which starts fresh.
	if _, err := table.Apply(authorityObs("a", 1, packet.AuthorityPrimary, at.Add(time.Second))); err != nil {
		t.Fatalf("primary should accept sequence 1: %v", err)
	}
}

func TestAuthorityDefaultsToPrimary(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := NewTable()
	legacy := obs(1, at) // no authority field, as older callers send
	table.Apply(legacy)
	snap := table.Snapshot(at)
	entry, _ := snap.Find("a", "eth1")
	if !entry.IsPrimary() || entry.AuthorityClass() != packet.AuthorityPrimary {
		t.Fatalf("omitted authority should mean primary: %#v", entry)
	}
}

func TestAuthorityClassCannotBeRelabelledInPlace(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := NewTable()
	table.Apply(authorityObs("a", 3, packet.AuthorityPrimary, at))
	// A frame that claims the same source key but a different class is refused
	// rather than silently promoting or demoting live state.
	if _, err := table.Apply(authorityObs("a", 4, packet.AuthorityMirror, at.Add(time.Second))); !errors.Is(err, ErrAuthorityMismatch) {
		t.Fatalf("expected authority mismatch, got %v", err)
	}
	entry, _ := table.Snapshot(at.Add(2*time.Second)).Find("a", "eth1")
	if !entry.IsPrimary() {
		t.Fatalf("a later mirror frame silently demoted a primary entry: %#v", entry)
	}
}
