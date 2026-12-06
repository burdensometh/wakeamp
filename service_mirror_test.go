package wakeamp

import (
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func mirrorInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		// A read-only capture of switch a. It declares only that it mirrors a;
		// the manifest must not require it to repeat a's chassis.
		"a-mirror": {Authority: topology.AuthorityMirror, MirrorOf: "a"},
	}}
}

func TestServiceMirrorSupplementsAndSurvivesPrimaryLoss(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: mirrorInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	observe := func(agent, local, chassis, port string, authority packet.Authority, seq uint64, when time.Time) {
		t.Helper()
		_, err := svc.ApplyObservation(packet.Observation{
			Agent: agent, LocalPort: local,
			Chassis: packet.Identity{Subtype: 7, Value: chassis},
			Port:    packet.Identity{Subtype: 5, Value: port},
			TTL:     10 * time.Second, Sequence: seq, ReceivedAt: when, Authority: authority,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// Primary confirmation in both directions.
	observe("a", "eth1", "b", "eth9", packet.AuthorityPrimary, 1, at)
	observe("b", "eth9", "a", "eth1", packet.AuthorityPrimary, 1, at)
	// The mirror agrees and is retained as extra evidence.
	observe("a-mirror", "eth1", "b", "eth9", packet.AuthorityMirror, 1, at.Add(5*time.Second))
	if v := svc.View(); len(v.Links) != 1 || v.Links[0].State != topology.Bilateral || v.Links[0].Basis != topology.BasisMixed {
		t.Fatalf("expected mixed bilateral link, got %#v", v.Links)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("verify with mirror evidence: %v", err)
	}

	// Both primaries expire; the mirror is still inside its TTL.
	if _, err := svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	v := svc.View()
	if len(v.Links) != 1 {
		t.Fatalf("live mirror evidence should keep the link present: %#v", v)
	}
	if v.Links[0].State != topology.PendingConfirmation || v.Links[0].Basis != topology.BasisMirror {
		t.Fatalf("expected pending/mirror, got %#v", v.Links[0])
	}
	explanation, ok := svc.ExplainLink(v.Links[0].ID)
	if !ok {
		t.Fatal("missing explanation")
	}
	if explanation.Basis != topology.BasisMirror {
		t.Fatalf("explanation must state the evidence class, got %q", explanation.Basis)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("verify after primary loss: %v", err)
	}

	// Restart: pending state survives; the mirror did not resurrect a bilateral
	// claim and its sequence did not become the primary's watermark.
	if err := svc.Save(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(Options{Clock: clock, Inventory: mirrorInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	reopenedView := reopened.View()
	if len(reopenedView.Links) != 1 || reopenedView.Links[0].State != topology.PendingConfirmation {
		t.Fatalf("reopen lost pending link: %#v", reopenedView)
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("verify after reopen: %v", err)
	}

	// Primary returns with a low sequence (its own watermark was 1): accepted.
	_, err = reopened.ApplyObservation(packet.Observation{
		Agent: "a", LocalPort: "eth1",
		Chassis: packet.Identity{Subtype: 7, Value: "b"},
		Port:    packet.Identity{Subtype: 5, Value: "eth9"},
		TTL:     10 * time.Second, Sequence: 2, ReceivedAt: clock.Now(),
	})
	if err != nil {
		t.Fatalf("primary recovery rejected: %v", err)
	}
	if v := reopened.View(); len(v.Links) != 1 || v.Links[0].Basis != topology.BasisMixed {
		t.Fatalf("recovered primary did not restore attributed evidence: %#v", v.Links)
	}
}

func TestServiceRejectsAuthorityRelabel(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	svc, err := New(Options{Clock: clock, Inventory: mirrorInventory(), StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	// The manifest declares a-mirror read-only; an observation that claims the
	// source is primary must not silently lift the restriction.
	_, err = svc.ApplyObservation(packet.Observation{
		Agent: "a-mirror", LocalPort: "eth1",
		Chassis: packet.Identity{Subtype: 7, Value: "b"},
		Port:    packet.Identity{Subtype: 5, Value: "eth9"},
		TTL:     10 * time.Second, Sequence: 1, ReceivedAt: at, Authority: packet.AuthorityPrimary,
	})
	if err == nil {
		t.Fatalf("expected declared mirror to reject primary claim")
	}
}
