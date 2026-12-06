package state

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func observation(agent, local, remote, rport string, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: rport}, TTL: 30 * time.Second, Sequence: seq, ReceivedAt: at}
}

func observe(id string, o packet.Observation, at time.Time) Batch {
	return Batch{ID: id, CommittedAt: at, Events: []Event{{Kind: Observe, Observation: &o, At: at}}}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

func appendRaw(t *testing.T, path string, data string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(data); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// writeV2Journal crafts a legacy v2 journal exactly as the v2 writer did:
// one envelope per line with the full-batch checksum.
func writeV2Journal(t *testing.T, path string, batches ...Batch) {
	t.Helper()
	var buf bytes.Buffer
	for _, b := range batches {
		sum, _, err := checksumBatch(b)
		if err != nil {
			t.Fatal(err)
		}
		line, err := json.Marshal(record{Version: 2, Checksum: sum, Batch: &b})
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func reopen(t *testing.T, dir string, table *neighbor.Table, at time.Time) (*Store, Recovery) {
	t.Helper()
	store, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := store.Recover(table, at)
	if err != nil {
		t.Fatal(err)
	}
	return store, receipt
}

func TestAtomicBatchAndRecovery(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	b := observation("b", "eth9", "a", "eth1", 1, at)
	snap, err := store.Commit(table, Batch{ID: "pair-1", CommittedAt: at, Events: []Event{{Kind: Observe, Observation: &a, At: at}, {Kind: Observe, Observation: &b, At: at}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Entries) != 2 {
		t.Fatalf("batch not complete")
	}
	fresh := neighbor.NewTable()
	_, receipt := reopen(t, dir, fresh, at.Add(time.Second))
	if receipt.EventsApplied != 2 || len(fresh.Snapshot(at.Add(time.Second)).Entries) != 2 {
		t.Fatalf("bad recovery %#v", receipt)
	}
}

func TestIgnoresPartialTail(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	store.Commit(table, observe("one", a, at))
	appendRaw(t, store.JournalPath(), "{partial")
	fresh := neighbor.NewTable()
	_, r := reopen(t, dir, fresh, at.Add(time.Second))
	if r.IgnoredTailBytes == 0 || len(fresh.Snapshot(at).Entries) != 1 {
		t.Fatalf("tail handling %#v", r)
	}
}

// A batch body with no confirm marker, a confirm marker with no body, and a
// confirm marker torn in half must all leave no trace in the topology.
func TestUnconfirmedAndOrphanRecordsHidden(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	if _, err := store.Commit(table, observe("committed", a, at)); err != nil {
		t.Fatal(err)
	}
	// Orphan confirm: a marker whose body never made it.
	marker, err := json.Marshal(record{Version: 3, Kind: recordConfirm, BatchID: "ghost", Checksum: "deadbeef"})
	if err != nil {
		t.Fatal(err)
	}
	if err := appendLine(store.JournalPath(), marker); err != nil {
		t.Fatal(err)
	}
	// Unconfirmed body: durable but never confirmed, as a crash between the
	// two writes would leave it.
	ghost := observation("ghost", "eth1", "b", "eth9", 1, at)
	body := observe("unconfirmed", ghost, at)
	sum, err := contentDigest(body)
	if err != nil {
		t.Fatal(err)
	}
	line, err := json.Marshal(record{Version: 3, Kind: recordBatch, Checksum: sum, Batch: &body})
	if err != nil {
		t.Fatal(err)
	}
	if err := appendLine(store.JournalPath(), line); err != nil {
		t.Fatal(err)
	}
	// A confirm marker torn in half.
	appendRaw(t, store.JournalPath(), `{"version":3,"kind":"conf`)

	fresh := neighbor.NewTable()
	store2, r := reopen(t, dir, fresh, at.Add(time.Second))
	if r.UnconfirmedBatches != 1 || r.OrphanConfirms != 1 || r.IgnoredTailBytes == 0 {
		t.Fatalf("recovery counters %#v", r)
	}
	snap := fresh.Snapshot(at)
	if len(snap.Entries) != 1 || fresh.Generation() != 1 {
		t.Fatalf("unconfirmed records leaked into topology: %#v generation %d", snap, fresh.Generation())
	}
	if _, ok := snap.Find("ghost", "eth1"); ok {
		t.Fatal("unconfirmed observation visible")
	}
	if store2.BatchStatus("unconfirmed").Committed || store2.BatchStatus("ghost").Committed {
		t.Fatal("uncommitted batches reported committed")
	}
	if !store2.BatchStatus("committed").Committed {
		t.Fatal("committed batch lost")
	}
}

// A torn tail must not hide later commits: the next append trims it first.
func TestCommitTrimsTornTail(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	if _, err := store.Commit(table, observe("one", a, at)); err != nil {
		t.Fatal(err)
	}
	appendRaw(t, store.JournalPath(), `{"version":3,"kind":"conf`)
	b := observation("b", "eth9", "a", "eth1", 1, at)
	if _, err := store.Commit(table, observe("two", b, at)); err != nil {
		t.Fatal(err)
	}
	fresh := neighbor.NewTable()
	_, r := reopen(t, dir, fresh, at.Add(time.Second))
	if len(fresh.Snapshot(at).Entries) != 2 {
		t.Fatalf("commit after torn tail lost: %#v", r)
	}
}

// The same batch id retried with identical content takes effect only once,
// even when stamped at a different time; different content is rejected. The
// rules hold across recovery.
func TestIdenticalRetryOnceAndConflictRejected(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	batch := observe("retry", a, at)
	snap1, err := store.Commit(table, batch)
	if err != nil {
		t.Fatal(err)
	}
	size := fileSize(t, store.JournalPath())
	snap2, err := store.Commit(table, batch)
	if err != nil {
		t.Fatal(err)
	}
	if snap2.Generation != snap1.Generation {
		t.Fatalf("identical retry took effect twice: %d != %d", snap2.Generation, snap1.Generation)
	}
	if got := fileSize(t, store.JournalPath()); got != size {
		t.Fatalf("identical retry appended to the journal")
	}
	restamped := batch
	restamped.CommittedAt = at.Add(time.Hour)
	if _, err := store.Commit(table, restamped); err != nil {
		t.Fatalf("restamped identical retry rejected: %v", err)
	}
	if got := fileSize(t, store.JournalPath()); got != size {
		t.Fatalf("restamped identical retry appended to the journal")
	}
	conflict := observe("retry", observation("a", "eth1", "c", "eth3", 2, at), at)
	if _, err := store.Commit(table, conflict); err == nil {
		t.Fatal("same id with different content accepted")
	}
	fresh := neighbor.NewTable()
	store2, _ := reopen(t, dir, fresh, at.Add(time.Second))
	if _, err := store2.Commit(fresh, batch); err != nil {
		t.Fatalf("identical retry after reopen rejected: %v", err)
	}
	if _, err := store2.Commit(fresh, conflict); err == nil {
		t.Fatal("conflict accepted after reopen")
	}
	if got := len(fresh.Snapshot(at).Entries); got != 1 {
		t.Fatalf("expected 1 entry, got %d", got)
	}
}

// Legacy v2 rows are replayed as committed batches; their ids and original
// checksums stay traceable, and idempotency covers them after the upgrade.
func TestLegacyV2JournalReplayedAndTraceable(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	b := observation("b", "eth9", "a", "eth1", 1, at)
	legacy1 := Batch{ID: "legacy-1", CommittedAt: at, PreviousGeneration: 0, ResultGeneration: 1, Events: []Event{{Kind: Observe, Observation: &a, At: at}}}
	legacy2 := Batch{ID: "legacy-2", CommittedAt: at, PreviousGeneration: 1, ResultGeneration: 2, Events: []Event{{Kind: Observe, Observation: &b, At: at}}}
	store, _ := Open(dir, nil)
	writeV2Journal(t, store.LegacyJournalPath(), legacy1, legacy2)
	legacyBytes, err := os.ReadFile(store.LegacyJournalPath())
	if err != nil {
		t.Fatal(err)
	}

	table := neighbor.NewTable()
	receipt, err := store.Recover(table, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.BatchesApplied != 2 || receipt.EventsApplied != 2 || receipt.LedgerBatches != 2 {
		t.Fatalf("legacy replay %#v", receipt)
	}
	want1, _, _ := checksumBatch(legacy1)
	want2, _, _ := checksumBatch(legacy2)
	for id, want := range map[string]string{"legacy-1": want1, "legacy-2": want2} {
		status := store.BatchStatus(id)
		if !status.Committed || status.Checksum != want || status.Source != SourceLegacyV2 {
			t.Fatalf("legacy batch %s not traceable: %#v want checksum %s", id, status, want)
		}
	}
	if _, err := store.Commit(table, legacy1); err != nil {
		t.Fatalf("identical legacy retry rejected: %v", err)
	}
	conflict := observe("legacy-1", observation("a", "eth1", "c", "eth3", 9, at), at)
	if _, err := store.Commit(table, conflict); err == nil {
		t.Fatal("legacy id reused with different content")
	}
	// New commits land in the v3 journal; the legacy file is never modified.
	d := observation("d", "eth2", "e", "eth4", 1, at)
	if _, err := store.Commit(table, observe("new-1", d, at)); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(store.LegacyJournalPath())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(legacyBytes, after) {
		t.Fatal("legacy journal modified")
	}
	report, err := store.Inspect()
	if err != nil {
		t.Fatal(err)
	}
	if report.UniqueBatches != 3 || len(report.Receipts()) != 3 {
		t.Fatalf("inspect %#v", report)
	}
	sources := map[string]string{}
	for _, summary := range report.Batches {
		sources[summary.ID] = summary.Source
		if !summary.Committed {
			t.Fatalf("batch %s not committed in report", summary.ID)
		}
	}
	if sources["legacy-1"] != SourceLegacyV2 || sources["new-1"] != SourceV3 {
		t.Fatalf("sources %#v", sources)
	}
}

// A v2-era state directory (snapshot-v2.json plus events-v2.jsonl) upgrades
// in place: the legacy snapshot loads, the legacy journal replays on top,
// and the next save writes a v3 snapshot that keeps the legacy commit record.
func TestLegacySnapshotAndJournalUpgrade(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(100, 0).UTC()
	store, _ := Open(dir, nil)
	a := observation("a", "eth1", "b", "eth9", 1, at)
	snapTable := neighbor.NewTable()
	if _, err := snapTable.Apply(a); err != nil {
		t.Fatal(err)
	}
	raw, err := json.MarshalIndent(snapTable.Snapshot(at), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "snapshot-v2.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	b := observation("b", "eth9", "a", "eth1", 1, at)
	post := Batch{ID: "post-snapshot", CommittedAt: at, PreviousGeneration: 1, ResultGeneration: 2, Events: []Event{{Kind: Observe, Observation: &b, At: at}}}
	writeV2Journal(t, store.LegacyJournalPath(), post)

	table := neighbor.NewTable()
	receipt, err := store.Recover(table, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !receipt.SnapshotLoaded || receipt.SnapshotGeneration != 1 {
		t.Fatalf("legacy snapshot %#v", receipt)
	}
	if receipt.BatchesApplied != 1 || table.Generation() != 2 {
		t.Fatalf("legacy replay %#v generation %d", receipt, table.Generation())
	}
	if got := len(table.Snapshot(at).Entries); got != 2 {
		t.Fatalf("entries %d", got)
	}
	if err := store.SaveSnapshot(table, at); err != nil {
		t.Fatal(err)
	}
	fresh := neighbor.NewTable()
	store2, upgraded := reopen(t, dir, fresh, at.Add(2*time.Second))
	if upgraded.SnapshotGeneration != 2 || fresh.Generation() != 2 || upgraded.BatchesApplied != 0 {
		t.Fatalf("upgraded snapshot %#v generation %d", upgraded, fresh.Generation())
	}
	status := store2.BatchStatus("post-snapshot")
	if !status.Committed || status.Source != SourceLegacyV2 {
		t.Fatalf("legacy batch lost after snapshot upgrade: %#v", status)
	}
	if got := len(fresh.Snapshot(at).Entries); got != 2 {
		t.Fatalf("entries after upgrade %d", got)
	}
}

// A snapshot subsumes the journal: replay must not apply committed batches a
// second time.
func TestSnapshotSkipsCommittedBatchesOnReplay(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	if _, err := store.Commit(table, observe("obs", a, at)); err != nil {
		t.Fatal(err)
	}
	withdraw := Batch{ID: "wd", CommittedAt: at, Events: []Event{{Kind: Withdraw, Agent: "a", LocalPort: "eth1", Sequence: 1, Reason: "done", At: at}}}
	if _, err := store.Commit(table, withdraw); err != nil {
		t.Fatal(err)
	}
	before := table.Generation()
	if err := store.SaveSnapshot(table, at); err != nil {
		t.Fatal(err)
	}
	fresh := neighbor.NewTable()
	store2, receipt := reopen(t, dir, fresh, at.Add(time.Second))
	if receipt.BatchesApplied != 0 {
		t.Fatalf("committed batches replayed over snapshot: %#v", receipt)
	}
	if fresh.Generation() != before {
		t.Fatalf("double apply moved generation %d -> %d", before, fresh.Generation())
	}
	entries := fresh.Snapshot(at).Entries
	if len(entries) != 1 || entries[0].Status != neighbor.Withdrawn {
		t.Fatalf("entries %#v", entries)
	}
	if receipt.LedgerBatches != 2 || !store2.BatchStatus("obs").Committed || !store2.BatchStatus("wd").Committed {
		t.Fatalf("ledger not restored %#v", receipt)
	}
}

// Compaction rotates the journal away; the snapshot ledger still proves
// which batches committed, and idempotency keeps working.
func TestCompactKeepsCommitStatus(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	b := observation("b", "eth9", "a", "eth1", 1, at)
	batchA := observe("A", a, at)
	batchB := observe("B", b, at)
	if _, err := store.Commit(table, batchA); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(table, batchB); err != nil {
		t.Fatal(err)
	}
	sumA := store.BatchStatus("A").Checksum
	if err := store.Compact(table, at); err != nil {
		t.Fatal(err)
	}
	if got := fileSize(t, store.JournalPath()); got != 0 {
		t.Fatalf("journal not rotated: %d bytes", got)
	}
	fresh := neighbor.NewTable()
	store2, receipt := reopen(t, dir, fresh, at.Add(time.Second))
	if !receipt.SnapshotLoaded || fresh.Generation() != 2 || len(fresh.Snapshot(at).Entries) != 2 {
		t.Fatalf("compacted recovery %#v generation %d", receipt, fresh.Generation())
	}
	statusA := store2.BatchStatus("A")
	if !statusA.Committed || statusA.Checksum != sumA || statusA.Source != SourceV3 {
		t.Fatalf("compacted batch status %#v", statusA)
	}
	if !store2.BatchStatus("B").Committed || store2.BatchStatus("nope").Committed {
		t.Fatal("ledger wrong after compaction")
	}
	if _, err := store2.Commit(fresh, batchA); err != nil {
		t.Fatalf("identical retry after compaction rejected: %v", err)
	}
	if got := fileSize(t, store2.JournalPath()); got != 0 {
		t.Fatal("no-op retry appended to the journal")
	}
	conflict := observe("A", observation("x", "eth1", "y", "eth2", 1, at), at)
	if _, err := store2.Commit(fresh, conflict); err == nil {
		t.Fatal("compacted id reused with different content")
	}
	c := observation("c", "eth1", "d", "eth2", 1, at)
	if _, err := store2.Commit(fresh, observe("C", c, at)); err != nil {
		t.Fatal(err)
	}
	again := neighbor.NewTable()
	store3, _ := reopen(t, dir, again, at.Add(2*time.Second))
	if again.Generation() != 3 || len(again.Snapshot(at).Entries) != 3 {
		t.Fatalf("post-compaction replay lost state: generation %d", again.Generation())
	}
	for _, id := range []string{"A", "B", "C"} {
		if !store3.BatchStatus(id).Committed {
			t.Fatalf("batch %s not committed after compaction cycle", id)
		}
	}
}
