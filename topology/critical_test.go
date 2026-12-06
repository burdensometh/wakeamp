package topology

import (
	"strings"
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

var critAt = time.Unix(100, 0).UTC()

func critInventory(names ...string) Inventory {
	inv := Inventory{Agents: map[string]Agent{}}
	for _, name := range names {
		inv.Agents[name] = Agent{Chassis: packet.Identity{Subtype: 7, Value: name}}
	}
	return inv
}

func observe(t *testing.T, table *neighbor.Table, inv Inventory, agent, local, remoteAgent, remotePort string) {
	t.Helper()
	remote, ok := inv.Agent(remoteAgent)
	if !ok {
		t.Fatalf("agent %s not in inventory", remoteAgent)
	}
	_, err := table.Apply(packet.Observation{Agent: agent, LocalPort: local, Chassis: remote.Chassis, Port: packet.Identity{Subtype: 5, Value: remotePort}, TTL: 30 * time.Second, Sequence: 1, ReceivedAt: critAt})
	if err != nil {
		t.Fatal(err)
	}
}

// bilateral makes two agents observe each other on the given ports.
func bilateral(t *testing.T, table *neighbor.Table, inv Inventory, agentA, portA, agentB, portB string) {
	t.Helper()
	observe(t, table, inv, agentA, portA, agentB, portB)
	observe(t, table, inv, agentB, portB, agentA, portA)
}

func critView(t *testing.T, table *neighbor.Table, inv Inventory) View {
	t.Helper()
	view := Reconcile(table.Snapshot(critAt.Add(time.Second)), inv)
	if err := view.Validate(); err != nil {
		t.Fatal(err)
	}
	return view
}

func linkBetween(t *testing.T, view View, inv Inventory, agentA, agentB string) Link {
	t.Helper()
	a, _ := inv.Agent(agentA)
	b, _ := inv.Agent(agentB)
	for _, link := range view.Links {
		pair := map[string]bool{link.A.Chassis: true, link.B.Chassis: true}
		if pair[a.Chassis.Canonical()] && pair[b.Chassis.Canonical()] {
			return link
		}
	}
	t.Fatalf("no link between %s and %s", agentA, agentB)
	return Link{}
}

func TestCriticalLinearChain(t *testing.T) {
	inv := critInventory("a", "b", "c")
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "b", "eth1")
	bilateral(t, table, inv, "b", "eth2", "c", "eth1")
	view := critView(t, table, inv)
	report, err := view.CriticalLinks("a", "c")
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != PathConnected {
		t.Fatalf("expected connected, got %s", report.Status)
	}
	ab := linkBetween(t, view, inv, "a", "b")
	bc := linkBetween(t, view, inv, "b", "c")
	if len(report.Links) != 2 || report.Links[0].ID != ab.ID || report.Links[1].ID != bc.ID {
		t.Fatalf("expected path-ordered [%s %s], got %#v", ab.ID, bc.ID, report.Links)
	}
	if report.Generation != view.Generation {
		t.Fatalf("report generation %d, view generation %d", report.Generation, view.Generation)
	}
	for _, link := range report.Links {
		if link.Generation != view.Generation {
			t.Fatalf("critical link %s generation %d, view generation %d", link.ID, link.Generation, view.Generation)
		}
		if len(link.Evidence) != 2 {
			t.Fatalf("critical link %s carries %d evidence rows, want 2", link.ID, len(link.Evidence))
		}
	}
	// The same query in canonical form and reverse direction flips the chain.
	reverse, err := view.CriticalLinks("7:C", "7:a")
	if err != nil {
		t.Fatal(err)
	}
	if len(reverse.Links) != 2 || reverse.Links[0].ID != bc.ID || reverse.Links[1].ID != ab.ID {
		t.Fatalf("expected reversed path, got %#v", reverse.Links)
	}
}

func TestCriticalParallelMembersRedundant(t *testing.T) {
	inv := critInventory("a", "b")
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "b", "eth1")
	bilateral(t, table, inv, "a", "eth2", "b", "eth2")
	view := critView(t, table, inv)
	report, err := view.CriticalLinks("a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != PathConnected {
		t.Fatalf("expected connected, got %s", report.Status)
	}
	if len(report.Links) != 0 {
		t.Fatalf("two independent members mean no unique link, got %#v", report.Links)
	}
}

func TestCriticalTriangleHasNoBridge(t *testing.T) {
	inv := critInventory("a", "b", "c")
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "b", "eth1")
	bilateral(t, table, inv, "b", "eth2", "c", "eth1")
	bilateral(t, table, inv, "a", "eth2", "c", "eth2")
	view := critView(t, table, inv)
	report, err := view.CriticalLinks("a", "c")
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != PathConnected || len(report.Links) != 0 {
		t.Fatalf("triangle should have no critical link, got %s %#v", report.Status, report.Links)
	}
}

func TestCriticalBridgeBesideRedundantPair(t *testing.T) {
	inv := critInventory("a", "b", "c")
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "b", "eth1")
	bilateral(t, table, inv, "b", "eth2", "c", "eth1")
	bilateral(t, table, inv, "b", "eth3", "c", "eth2")
	view := critView(t, table, inv)
	report, err := view.CriticalLinks("a", "c")
	if err != nil {
		t.Fatal(err)
	}
	ab := linkBetween(t, view, inv, "a", "b")
	if report.Status != PathConnected || len(report.Links) != 1 || report.Links[0].ID != ab.ID {
		t.Fatalf("only the single a-b link is critical, got %s %#v", report.Status, report.Links)
	}
}

func TestCriticalInsufficientEvidence(t *testing.T) {
	inv := critInventory("a", "b", "c")
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "b", "eth1")
	observe(t, table, inv, "b", "eth2", "c", "eth1") // single-sided only
	view := critView(t, table, inv)
	report, err := view.CriticalLinks("a", "c")
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != PathInsufficientEvidence {
		t.Fatalf("unconfirmed edge should downgrade to insufficient-evidence, got %s", report.Status)
	}
	if len(report.Links) != 0 {
		t.Fatalf("no confirmed unique path may be reported, got %#v", report.Links)
	}
}

func TestCriticalDisconnected(t *testing.T) {
	inv := critInventory("a", "b", "c", "d")
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "b", "eth1")
	bilateral(t, table, inv, "c", "eth1", "d", "eth1")
	view := critView(t, table, inv)
	report, err := view.CriticalLinks("a", "d")
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != PathDisconnected {
		t.Fatalf("expected disconnected, got %s", report.Status)
	}
}

func TestCriticalUnknownAndSameChassis(t *testing.T) {
	inv := critInventory("a", "b")
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "b", "eth1")
	view := critView(t, table, inv)
	report, err := view.CriticalLinks("a", "ghost")
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != PathDisconnected || report.To != "ghost" {
		t.Fatalf("unknown chassis must be disconnected, got %s to=%q", report.Status, report.To)
	}
	same, err := view.CriticalLinks("a", "7:a")
	if err != nil {
		t.Fatal(err)
	}
	if same.Status != PathConnected || len(same.Links) != 0 {
		t.Fatalf("same chassis is trivially connected, got %s %#v", same.Status, same.Links)
	}
	if _, err := view.CriticalLinks("", "a"); err == nil {
		t.Fatalf("empty chassis name must be rejected")
	}
}

func TestCriticalAmbiguousChassis(t *testing.T) {
	inv := critInventory("a", "x1", "x2")
	inv.Agents["x1"] = Agent{Chassis: packet.Identity{Subtype: 7, Value: "x"}}
	inv.Agents["x2"] = Agent{Chassis: packet.Identity{Subtype: 4, Value: "x"}}
	table := neighbor.NewTable()
	bilateral(t, table, inv, "a", "eth1", "x1", "eth1")
	bilateral(t, table, inv, "a", "eth2", "x2", "eth1")
	view := critView(t, table, inv)
	if _, err := view.CriticalLinks("a", "x"); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("bare value spanning two subtypes must be ambiguous, got %v", err)
	}
	if _, err := view.CriticalLinks("a", "4:x"); err != nil {
		t.Fatalf("canonical form must resolve, got %v", err)
	}
}
