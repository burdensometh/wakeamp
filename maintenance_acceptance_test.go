package wakeamp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"wakeamp"
	"wakeamp/api"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

// This file exercises the planned-maintenance retention contract end to end
// through the public Service/HTTP API. Test and helper names carry the
// MaintAccept prefix so they cannot collide with package-local harness tests.

const (
	maintAcceptTTL       = 10 * time.Second
	maintAcceptRetention = 60 * time.Second
)

func maintAcceptTime() time.Time { return time.Unix(1_700_000_000, 0).UTC() }

func maintAcceptInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
}

func maintAcceptObs(agent, local, remote, remotePort string, seq uint64, ttl time.Duration, at time.Time) packet.Observation {
	return packet.Observation{
		Agent:      agent,
		LocalPort:  local,
		Chassis:    packet.Identity{Subtype: 7, Value: remote},
		Port:       packet.Identity{Subtype: 5, Value: remotePort},
		TTL:        ttl,
		Sequence:   seq,
		ReceivedAt: at,
	}
}

// maintAcceptHarness wires a manual clock, temp state dir and a retention-enabled
// service with the standard a<->b bilateral pair.
type maintAcceptHarness struct {
	t       *testing.T
	clock   *expiry.ManualClock
	dir     string
	svc     *wakeamp.Service
	t0      time.Time
	holdEnd time.Time // t0 + TTL + retention
	linkID  string
}

func newMaintAcceptHarness(t *testing.T, retention time.Duration) *maintAcceptHarness {
	t.Helper()
	t0 := maintAcceptTime()
	clock := expiry.NewManualClock(t0)
	dir := t.TempDir()
	o := wakeamp.Options{Clock: clock, Inventory: maintAcceptInventory(), StateDir: dir, MaintenanceRetention: retention}
	svc, err := wakeamp.New(o)
	if err != nil {
		t.Fatalf("New service: %v", err)
	}
	h := &maintAcceptHarness{t: t, clock: clock, dir: dir, svc: svc, t0: t0, holdEnd: t0.Add(maintAcceptTTL + retention)}
	h.establishBilateral(1, t0)
	view := svc.View()
	if len(view.Links) != 1 || view.Links[0].State != topology.Bilateral {
		t.Fatalf("expected one bilateral link, got %#v", view.Links)
	}
	h.linkID = view.Links[0].ID
	return h
}

func (h *maintAcceptHarness) establishBilateral(seq uint64, at time.Time) {
	h.t.Helper()
	if _, err := h.svc.ApplyObservation(maintAcceptObs("a", "eth1", "b", "eth9", seq, maintAcceptTTL, at)); err != nil {
		h.t.Fatalf("apply a->b: %v", err)
	}
	if _, err := h.svc.ApplyObservation(maintAcceptObs("b", "eth9", "a", "eth1", seq, maintAcceptTTL, at)); err != nil {
		h.t.Fatalf("apply b->a: %v", err)
	}
}

func (h *maintAcceptHarness) maintenanceLink() topology.Link {
	h.t.Helper()
	v := h.svc.View()
	if len(v.Links) != 1 {
		h.t.Fatalf("expected exactly one link, got %d: %#v", len(v.Links), v.Links)
	}
	return v.Links[0]
}

// Clause: a bilaterally confirmed link whose TTL expires is retained with the
// same id in the maintenance state for the retention window; move detection
// must not treat it as a new move; audit/oracle stay consistent.
func TestMaintAccept_TTLExpiryRetainsMaintenanceAndIsNotMove(t *testing.T) {
	h := newMaintAcceptHarness(t, maintAcceptRetention)
	before := h.svc.View()
	if len(before.Links) != 1 || before.Links[0].State != topology.Bilateral {
		t.Fatalf("precondition bilateral: %#v", before.Links)
	}

	if _, err := h.svc.Advance(11 * time.Second); err != nil { // past the 10s TTL
		t.Fatalf("advance: %v", err)
	}
	now := h.clock.Now()
	if !now.Equal(h.t0.Add(11 * time.Second)) {
		t.Fatalf("clock now=%v", now)
	}
	link := h.maintenanceLink()
	if link.ID != h.linkID {
		t.Fatalf("link id changed: before=%s after=%s", h.linkID, link.ID)
	}
	if link.State != topology.Maintenance {
		t.Fatalf("expected maintenance state, got %q (%#v)", link.State, link)
	}
	if len(link.Evidence) != 2 {
		t.Fatalf("preserved evidence count=%d, want 2", len(link.Evidence))
	}
	if link.MaintenanceUntil == nil || !link.MaintenanceUntil.Equal(h.holdEnd) {
		t.Fatalf("maintenance_until=%v want %v", link.MaintenanceUntil, h.holdEnd)
	}
	foundReason := false
	for _, r := range link.Reasons {
		if r == "maintenance-retention" {
			foundReason = true
		}
	}
	if !foundReason {
		t.Fatalf("missing maintenance-retention reason: %v", link.Reasons)
	}

	after := h.svc.View()
	if moves := topology.DetectMoves(before, after); len(moves) != 0 {
		t.Fatalf("maintenance continuation reported as moves: %#v", moves)
	}
	// A diff from the bilateral generation must show a state change on the
	// same link id, not a remove+add pair.
	changes, err := h.svc.Diff(before.Generation)
	if err != nil {
		t.Fatalf("diff: %v", err)
	}
	if len(changes) != 1 || changes[0].Kind != "changed" || changes[0].After == nil || changes[0].After.ID != h.linkID {
		t.Fatalf("expected one changed same-id link, got %#v", changes)
	}
	if err := h.svc.Verify(); err != nil {
		t.Fatalf("verify (online vs cold oracle): %v", err)
	}
	if report := h.svc.Audit(); report.Error() != nil {
		t.Fatalf("audit violations: %s", report.Error())
	}
}

// Clause: a bidirectional refresh inside the window restores the normal
// bilateral state with the same link id and clears the maintenance deadline.
func TestMaintAccept_BidirectionalRefreshRestoresNormal(t *testing.T) {
	h := newMaintAcceptHarness(t, maintAcceptRetention)
	if _, err := h.svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	held := h.maintenanceLink()
	if held.State != topology.Maintenance {
		t.Fatalf("precondition: %s", held.State)
	}

	refreshAt := h.clock.Now()
	h.establishBilateral(2, refreshAt) // both directions, new sequence, fresh TTL
	restored := h.maintenanceLink()
	if restored.State != topology.Bilateral {
		t.Fatalf("refresh did not restore bilateral: %s (%#v)", restored.State, restored)
	}
	if restored.ID != h.linkID {
		t.Fatalf("refresh changed link id %s -> %s", h.linkID, restored.ID)
	}
	if restored.MaintenanceUntil != nil {
		t.Fatalf("maintenance deadline not cleared: %v", *restored.MaintenanceUntil)
	}
	for _, ev := range restored.Evidence {
		if ev.Sequence != 2 {
			t.Fatalf("evidence sequence=%d want 2", ev.Sequence)
		}
	}
	if moves := topology.DetectMoves(h.svc.View(), h.svc.View()); len(moves) != 0 {
		t.Fatalf("self compare moves: %#v", moves)
	}
	if err := h.svc.Verify(); err != nil {
		t.Fatalf("verify after refresh: %v", err)
	}
}

// Clause: if the window elapses without a refresh the link is deleted.
func TestMaintAccept_WindowExpiryWithoutRefreshDeletes(t *testing.T) {
	h := newMaintAcceptHarness(t, maintAcceptRetention)
	if _, err := h.svc.Advance(11 * time.Second); err != nil { // enter maintenance
		t.Fatal(err)
	}
	if h.maintenanceLink().State != topology.Maintenance {
		t.Fatal("precondition maintenance")
	}
	if _, err := h.svc.Advance(maintAcceptRetention + time.Second); err != nil { // past hold end
		t.Fatal(err)
	}
	if v := h.svc.View(); len(v.Links) != 0 {
		t.Fatalf("link survived retention expiry: %#v", v.Links)
	}
	if err := h.svc.Verify(); err != nil {
		t.Fatalf("verify after deletion: %v", err)
	}
}

// Clause: an explicit TTL=0 observation during maintenance ends retention
// immediately and removes the link.
func TestMaintAccept_TTLZeroWithdrawEndsHoldImmediately(t *testing.T) {
	h := newMaintAcceptHarness(t, maintAcceptRetention)
	if _, err := h.svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	if h.maintenanceLink().State != topology.Maintenance {
		t.Fatal("precondition maintenance")
	}
	zero := maintAcceptObs("a", "eth1", "b", "eth9", 2, 0, h.clock.Now())
	if _, err := h.svc.ApplyObservation(zero); err != nil {
		t.Fatalf("ttl-zero observation: %v", err)
	}
	if v := h.svc.View(); len(v.Links) != 0 {
		t.Fatalf("TTL=0 did not end retention: %#v", v.Links)
	}
	if err := h.svc.Verify(); err != nil {
		t.Fatalf("verify after ttl-zero: %v", err)
	}
	snap := h.svc.Snapshot()
	e, ok := snap.Find("a", "eth1")
	if !ok || e.Status != "withdrawn" || e.WithdrawalReason != "ttl-zero" {
		t.Fatalf("ttl-zero entry not withdrawn: %#v ok=%v", e, ok)
	}
}

// Clause: a normal operator withdrawal during maintenance also ends it.
func TestMaintAccept_ExplicitWithdrawEndsHoldImmediately(t *testing.T) {
	h := newMaintAcceptHarness(t, maintAcceptRetention)
	if _, err := h.svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.Withdraw("b", "eth9", "planned-maintenance-abort", 2); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	if v := h.svc.View(); len(v.Links) != 0 {
		t.Fatalf("withdrawal did not end retention: %#v", v.Links)
	}
}

// Clause: deleting the device/port from the inventory ends retention at once.
func TestMaintAccept_InventoryDeletionEndsHoldImmediately(t *testing.T) {
	h := newMaintAcceptHarness(t, maintAcceptRetention)
	if _, err := h.svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	if h.maintenanceLink().State != topology.Maintenance {
		t.Fatal("precondition maintenance")
	}
	reduced := maintAcceptInventory()
	delete(reduced.Agents, "a")
	if err := h.svc.SetInventory(reduced); err != nil {
		t.Fatalf("set inventory: %v", err)
	}
	v := h.svc.View()
	if len(v.Links) != 0 {
		t.Fatalf("inventory deletion did not end retention: %#v", v.Links)
	}
	foundUnknown := false
	for _, a := range v.UnknownAgents {
		if a == "a" {
			foundUnknown = true
		}
	}
	if !foundUnknown {
		t.Fatalf("deleted agent not reported unknown: %v", v.UnknownAgents)
	}
}

// Clause: restart must anchor the window to the persisted TTL deadline; the
// retention duration is not restarted at reopen.
func TestMaintAccept_RestartDoesNotRestartRetention(t *testing.T) {
	t0 := maintAcceptTime()
	dir := t.TempDir()
	clock1 := expiry.NewManualClock(t0)
	svc1, err := wakeamp.New(wakeamp.Options{Clock: clock1, Inventory: maintAcceptInventory(), StateDir: dir, MaintenanceRetention: maintAcceptRetention})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []packet.Observation{
		maintAcceptObs("a", "eth1", "b", "eth9", 1, maintAcceptTTL, t0),
		maintAcceptObs("b", "eth9", "a", "eth1", 1, maintAcceptTTL, t0),
	} {
		if _, err := svc1.ApplyObservation(o); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc1.Advance(11 * time.Second); err != nil { // t0+11, hold until t0+70
		t.Fatal(err)
	}
	if l := svc1.View().Links[0]; l.State != topology.Maintenance || !l.MaintenanceUntil.Equal(t0.Add(70*time.Second)) {
		t.Fatalf("first run maintenance wrong: %#v", l)
	}
	if err := svc1.Save(); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}

	// Reopen at the same absolute instant with a fresh clock (process restart).
	clock2 := expiry.NewManualClock(t0.Add(11 * time.Second))
	svc2, err := wakeamp.New(wakeamp.Options{Clock: clock2, Inventory: maintAcceptInventory(), StateDir: dir, MaintenanceRetention: maintAcceptRetention})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	v2 := svc2.View()
	if len(v2.Links) != 1 || v2.Links[0].State != topology.Maintenance {
		t.Fatalf("reopen lost maintenance hold: %#v", v2.Links)
	}
	if !v2.Links[0].MaintenanceUntil.Equal(t0.Add(70 * time.Second)) {
		t.Fatalf("reopen restarted the window: until=%v want %v", v2.Links[0].MaintenanceUntil, t0.Add(70*time.Second))
	}
	if err := svc2.Verify(); err != nil {
		t.Fatalf("verify after reopen: %v", err)
	}
	// 58s more -> t0+69, still inside the anchored window.
	if _, err := svc2.Advance(58 * time.Second); err != nil {
		t.Fatal(err)
	}
	if v := svc2.View(); len(v.Links) != 1 || v.Links[0].State != topology.Maintenance {
		t.Fatalf("still within anchored window but view=%#v", v.Links)
	}
	// One more second reaches t0+70 (the anchored end) -> deleted at expiry.
	if _, err := svc2.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	if v := svc2.View(); len(v.Links) != 0 {
		t.Fatalf("anchored window expiry did not delete: %#v", v.Links)
	}

	// Restart after the window has elapsed must not resurrect the link.
	dir2 := t.TempDir()
	clock3 := expiry.NewManualClock(t0)
	svc3, err := wakeamp.New(wakeamp.Options{Clock: clock3, Inventory: maintAcceptInventory(), StateDir: dir2, MaintenanceRetention: maintAcceptRetention})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []packet.Observation{
		maintAcceptObs("a", "eth1", "b", "eth9", 1, maintAcceptTTL, t0),
		maintAcceptObs("b", "eth9", "a", "eth1", 1, maintAcceptTTL, t0),
	} {
		if _, err := svc3.ApplyObservation(o); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc3.Advance(11*time.Second + maintAcceptRetention); err != nil { // t0+71
		t.Fatal(err)
	}
	if err := svc3.Save(); err != nil {
		t.Fatal(err)
	}
	clock4 := expiry.NewManualClock(t0.Add(71 * time.Second))
	svc4, err := wakeamp.New(wakeamp.Options{Clock: clock4, Inventory: maintAcceptInventory(), StateDir: dir2, MaintenanceRetention: maintAcceptRetention})
	if err != nil {
		t.Fatal(err)
	}
	if v := svc4.View(); len(v.Links) != 0 {
		t.Fatalf("restart resurrected expired maintenance link: %#v", v.Links)
	}
}

// Zero retention (default) keeps the historical immediate-expiry behavior.
func TestMaintAccept_DefaultDisabledRemovesImmediately(t *testing.T) {
	t0 := maintAcceptTime()
	clock := expiry.NewManualClock(t0)
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: maintAcceptInventory(), StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []packet.Observation{
		maintAcceptObs("a", "eth1", "b", "eth9", 1, maintAcceptTTL, t0),
		maintAcceptObs("b", "eth9", "a", "eth1", 1, maintAcceptTTL, t0),
	} {
		if _, err := svc.ApplyObservation(o); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	if v := svc.View(); len(v.Links) != 0 {
		t.Fatalf("default policy should remove expired link, got %#v", v.Links)
	}
	if svc.MaintenanceRetention() != 0 {
		t.Fatalf("expected zero retention, got %s", svc.MaintenanceRetention())
	}
}

// The MaintenanceHold option spelling is accepted as the retention policy.
func TestMaintAccept_OptionAliasHold(t *testing.T) {
	t0 := maintAcceptTime()
	clock := expiry.NewManualClock(t0)
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: maintAcceptInventory(), StateDir: t.TempDir(), MaintenanceHold: maintAcceptRetention})
	if err != nil {
		t.Fatal(err)
	}
	if got := svc.MaintenanceRetention(); got != maintAcceptRetention {
		t.Fatalf("alias not wired: %s", got)
	}
	for _, o := range []packet.Observation{
		maintAcceptObs("a", "eth1", "b", "eth9", 1, maintAcceptTTL, t0),
		maintAcceptObs("b", "eth9", "a", "eth1", 1, maintAcceptTTL, t0),
	} {
		if _, err := svc.ApplyObservation(o); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	if l := svc.View().Links; len(l) != 1 || l[0].State != topology.Maintenance {
		t.Fatalf("alias retention did not produce maintenance: %#v", l)
	}
}

// The HTTP surface exposes the maintenance state on /v1/links and the policy on
// /v1/maintenance through the exported client.
func TestMaintAccept_HTTPEndpoints(t *testing.T) {
	t0 := maintAcceptTime()
	clock := expiry.NewManualClock(t0)
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: maintAcceptInventory(), StateDir: t.TempDir(), MaintenanceRetention: maintAcceptRetention})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(api.New(svc).Handler())
	defer srv.Close()
	client := api.NewClient(srv.URL)
	ctx := context.Background()

	if _, err := client.Observe(ctx, maintAcceptObs("a", "eth1", "b", "eth9", 1, maintAcceptTTL, t0)); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Observe(ctx, maintAcceptObs("b", "eth9", "a", "eth1", 1, maintAcceptTTL, t0)); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Advance(ctx, 11*time.Second); err != nil {
		t.Fatal(err)
	}
	view, err := client.Links(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Links) != 1 || view.Links[0].State != topology.Maintenance {
		t.Fatalf("HTTP links unexpected: %#v", view.Links)
	}
	if view.Links[0].MaintenanceUntil == nil || !view.Links[0].MaintenanceUntil.Equal(t0.Add(70*time.Second)) {
		t.Fatalf("HTTP maintenance_until wrong: %#v", view.Links[0].MaintenanceUntil)
	}
	report, err := client.Maintenance(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if report.RetentionNanoseconds != int64(maintAcceptRetention) || len(report.MaintenanceLinks) != 1 {
		t.Fatalf("maintenance report wrong: %#v", report)
	}

	// Raw JSON contract check: the state string is exactly "maintenance".
	resp, err := http.Get(srv.URL + "/v1/links")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var raw struct {
		Data struct {
			Links []map[string]any `json:"links"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	if len(raw.Data.Links) != 1 || raw.Data.Links[0]["state"] != string(topology.Maintenance) {
		t.Fatalf("raw JSON state wrong: %#v", raw.Data.Links)
	}
}
