package wakeamp

import (
	"fmt"
	"reflect"
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/state"
	"wakeamp/topology"
)

const fabricPairs = 2048 // 4096 local ports, two directions each

func fabricAgent(i int) string { return fmt.Sprintf("sw-%05d", i) }

func fabricInventory() topology.Inventory {
	inventory := topology.Inventory{Agents: map[string]topology.Agent{}}
	for i := 0; i < fabricPairs*2; i++ {
		name := fabricAgent(i)
		inventory.Agents[name] = topology.Agent{Chassis: packet.Identity{Subtype: 7, Value: name}}
	}
	inventory.Agents["rogue"] = topology.Agent{Chassis: packet.Identity{Subtype: 7, Value: "rogue"}}
	return inventory
}

func fabricObservation(agent, remote string, seq uint64, agg string, at time.Time) packet.Observation {
	return packet.Observation{
		Agent:         agent,
		LocalPort:     "eth1",
		Chassis:       packet.Identity{Subtype: 7, Value: remote},
		Port:          packet.Identity{Subtype: 5, Value: "eth1"},
		TTL:           10 * time.Minute,
		Sequence:      seq,
		ReceivedAt:    at,
		AggregationID: agg,
	}
}

func fabricBootstrapEvents(at time.Time) []state.Event {
	events := make([]state.Event, 0, fabricPairs*2)
	for i := 0; i < fabricPairs; i++ {
		left := fabricObservation(fabricAgent(2*i), fabricAgent(2*i+1), 1, "", at)
		right := fabricObservation(fabricAgent(2*i+1), fabricAgent(2*i), 1, "", at)
		events = append(events,
			state.Event{Kind: state.Observe, Observation: &left, At: at},
			state.Event{Kind: state.Observe, Observation: &right, At: at},
		)
	}
	return events
}

// assertPublishedEqualsFull proves the published view for gen is exactly what
// a full Reconcile of the same generation produces.
func assertPublishedEqualsFull(t *testing.T, svc *Service, gen uint64) {
	t.Helper()
	published, ok := svc.ViewAt(gen)
	if !ok {
		t.Fatalf("generation %d was not published", gen)
	}
	full := svc.View()
	if full.Generation != gen {
		t.Fatalf("current generation %d, want %d", full.Generation, gen)
	}
	if !reflect.DeepEqual(published, full) {
		t.Fatalf("published view for generation %d differs from full reconcile", gen)
	}
}

func linkWithSource(view topology.View, source string) (topology.Link, bool) {
	for _, link := range view.Links {
		for _, evidence := range link.Evidence {
			if evidence.Source == source {
				return link, true
			}
		}
	}
	return topology.Link{}, false
}

func TestIncrementalPublishing4096Ports(t *testing.T) {
	at := time.Unix(1_800_000_000, 0).UTC()
	clock := expiry.NewManualClock(at)
	svc, err := New(Options{Clock: clock, Inventory: fabricInventory(), StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	// Bootstrap the whole fabric in one batch: 4096 port observations must
	// publish exactly one new generation.
	publishedBefore := len(svc.viewOrder)
	snap, err := svc.CommitBatch("fabric-bootstrap", fabricBootstrapEvents(at))
	if err != nil {
		t.Fatal(err)
	}
	if snap.Generation != fabricPairs*2 {
		t.Fatalf("bootstrap generation %d, want %d", snap.Generation, fabricPairs*2)
	}
	if got := len(svc.viewOrder) - publishedBefore; got != 1 {
		t.Fatalf("bootstrap published %d generations, want exactly 1", got)
	}
	view := svc.View()
	if len(view.Links) != fabricPairs {
		t.Fatalf("bootstrap produced %d links, want %d", len(view.Links), fabricPairs)
	}
	for _, link := range view.Links {
		if link.State != topology.Bilateral {
			t.Fatalf("link %s is %s after bilateral bootstrap", link.ID, link.State)
		}
	}
	assertPublishedEqualsFull(t, svc, snap.Generation)

	// Refresh one port with a newer sequence: only its link may be recomputed.
	refresh := fabricObservation(fabricAgent(0), fabricAgent(1), 2, "", at)
	if _, err := svc.ApplyObservation(refresh); err != nil {
		t.Fatal(err)
	}
	if derived := svc.reconciler.LastDerived(); derived == 0 || derived > 4 {
		t.Fatalf("single-port refresh recomputed %d of %d links", derived, fabricPairs)
	}
	gen := svc.View().Generation
	assertPublishedEqualsFull(t, svc, gen)
	link, ok := linkWithSource(svc.View(), refresh.SourceKey())
	if !ok || link.State != topology.Bilateral {
		t.Fatalf("refreshed link missing or not bilateral: %#v", link)
	}

	// Withdraw one direction: the link flips to single-sided.
	if _, err := svc.Withdraw(fabricAgent(3), "eth1", "maintenance", 2); err != nil {
		t.Fatal(err)
	}
	gen = svc.View().Generation
	assertPublishedEqualsFull(t, svc, gen)
	link, ok = linkWithSource(svc.View(), fabricAgent(2)+"/eth1")
	if !ok || link.State != topology.SingleSided {
		t.Fatalf("withdrawn link should be single-sided: %#v", link)
	}

	// Re-observe the withdrawn direction: the link flips back to bilateral.
	if _, err := svc.ApplyObservation(fabricObservation(fabricAgent(3), fabricAgent(2), 3, "", at)); err != nil {
		t.Fatal(err)
	}
	gen = svc.View().Generation
	assertPublishedEqualsFull(t, svc, gen)
	link, ok = linkWithSource(svc.View(), fabricAgent(2)+"/eth1")
	if !ok || link.State != topology.Bilateral {
		t.Fatalf("re-observed link should be bilateral: %#v", link)
	}

	// A third agent claiming an already-claimed remote endpoint triggers a
	// dual-homing conflict on exactly the two links touching that endpoint.
	if _, err := svc.ApplyObservation(fabricObservation("rogue", fabricAgent(11), 1, "", at)); err != nil {
		t.Fatal(err)
	}
	gen = svc.View().Generation
	assertPublishedEqualsFull(t, svc, gen)
	if derived := svc.reconciler.LastDerived(); derived == 0 || derived > 4 {
		t.Fatalf("dual-home change recomputed %d links", derived)
	}
	conflicted := 0
	for _, l := range svc.View().Links {
		if l.State == topology.Conflicted {
			conflicted++
		}
	}
	if conflicted != 2 {
		t.Fatalf("dual-home claim left %d conflicted links, want 2", conflicted)
	}

	// Aggregation id mismatch conflicts the pair; aligning the ids resolves it.
	aggEvents := []state.Event{
		{Kind: state.Observe, Observation: ptr(fabricObservation(fabricAgent(20), fabricAgent(21), 2, "bundle-a", at)), At: at},
		{Kind: state.Observe, Observation: ptr(fabricObservation(fabricAgent(21), fabricAgent(20), 2, "bundle-b", at)), At: at},
	}
	if _, err := svc.CommitBatch("agg-mismatch", aggEvents); err != nil {
		t.Fatal(err)
	}
	gen = svc.View().Generation
	assertPublishedEqualsFull(t, svc, gen)
	link, ok = linkWithSource(svc.View(), fabricAgent(20)+"/eth1")
	if !ok || link.State != topology.Conflicted || link.Confidence != 15 {
		t.Fatalf("aggregation mismatch should conflict the pair: %#v", link)
	}
	if _, err := svc.ApplyObservation(fabricObservation(fabricAgent(21), fabricAgent(20), 3, "bundle-a", at)); err != nil {
		t.Fatal(err)
	}
	gen = svc.View().Generation
	assertPublishedEqualsFull(t, svc, gen)
	link, ok = linkWithSource(svc.View(), fabricAgent(20)+"/eth1")
	if !ok || link.State != topology.Bilateral || link.AggregationID != "bundle-a" {
		t.Fatalf("aligned aggregation should resolve the conflict: %#v", link)
	}

	// A batch touching twenty ports publishes exactly one new generation and
	// no intermediate ones.
	before := svc.View().Generation
	publishedBefore = len(svc.viewOrder)
	batchEvents := make([]state.Event, 0, 20)
	for i := 100; i < 120; i++ {
		o := fabricObservation(fabricAgent(2*i), fabricAgent(2*i+1), 2, "", at)
		batchEvents = append(batchEvents, state.Event{Kind: state.Observe, Observation: &o, At: at})
	}
	batchSnap, err := svc.CommitBatch("refresh-20", batchEvents)
	if err != nil {
		t.Fatal(err)
	}
	if batchSnap.Generation != before+20 {
		t.Fatalf("batch generation %d, want %d", batchSnap.Generation, before+20)
	}
	if got := len(svc.viewOrder) - publishedBefore; got != 1 {
		t.Fatalf("twenty-port batch published %d generations, want exactly 1", got)
	}
	if _, ok := svc.ViewAt(before + 1); ok {
		t.Fatalf("intermediate generation %d was published", before+1)
	}
	assertPublishedEqualsFull(t, svc, batchSnap.Generation)

	// Re-committing an applied batch id is rejected by the store and leaves
	// the published view untouched.
	if _, err := svc.CommitBatch("refresh-20", batchEvents); err == nil {
		t.Fatal("reused batch id was not rejected")
	}
	if got := svc.View().Generation; got != batchSnap.Generation {
		t.Fatalf("rejected batch moved generation to %d", got)
	}
	assertPublishedEqualsFull(t, svc, batchSnap.Generation)

	// A batch whose events are all no-ops moves no generation; committing it
	// again hits the idempotent path and still publishes a consistent view.
	noop := fabricObservation(fabricAgent(200), fabricAgent(201), 2, "", at)
	noopEvents := []state.Event{{Kind: state.Observe, Observation: &noop, At: at}}
	noopSnap, err := svc.CommitBatch("noop-batch", noopEvents)
	if err != nil {
		t.Fatal(err)
	}
	if noopSnap.Generation != batchSnap.Generation {
		t.Fatalf("no-op batch moved generation to %d", noopSnap.Generation)
	}
	if _, err := svc.CommitBatch("noop-batch", noopEvents); err != nil {
		t.Fatalf("idempotent recommit failed: %v", err)
	}
	assertPublishedEqualsFull(t, svc, batchSnap.Generation)

	// The independent cold oracle agrees with the incrementally published
	// state at this point.
	if err := svc.Verify(); err != nil {
		t.Fatalf("oracle verification failed: %v", err)
	}

	// Reopen: without any change records the service must fall back to a full
	// rebuild and still publish identical views afterwards.
	if err := svc.Save(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(Options{Clock: clock, Inventory: fabricInventory(), StateDir: svc.StateDirectory()})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(reopened.View().Links); got != len(svc.View().Links) {
		t.Fatalf("reopened view has %d links, want %d", got, len(svc.View().Links))
	}
	if _, err := reopened.ApplyObservation(fabricObservation(fabricAgent(40), fabricAgent(41), 2, "", at)); err != nil {
		t.Fatal(err)
	}
	if derived := reopened.reconciler.LastDerived(); derived == 0 || derived > 4 {
		t.Fatalf("post-recovery refresh recomputed %d links", derived)
	}
	assertPublishedEqualsFull(t, reopened, reopened.View().Generation)

	// Expiry sweeps every link away through the incremental path as well.
	if _, err := svc.Advance(11 * time.Minute); err != nil {
		t.Fatal(err)
	}
	gen = svc.View().Generation
	if got := len(svc.View().Links); got != 0 {
		t.Fatalf("expiry left %d links", got)
	}
	assertPublishedEqualsFull(t, svc, gen)
}

func ptr(o packet.Observation) *packet.Observation { return &o }
