# WakeAmp

WakeAmp turns LLDP observations into an evidence-preserving physical-link view. It accepts raw Ethernet LLDP frames or structured observations, keeps per-local-port sequence and TTL state, merges reciprocal observations, persists atomic batches, and exposes a small HTTP API plus an independent cold reconciliation check.

The service is intended for an owned lab, an offline capture, or a simulator. It does not open packet sockets, send LLDP frames, scan addresses, calculate routes, learn forwarding MACs, or manage multicast membership.

## Run

```sh
go test ./...
go run ./cmd/wakeamp -config examples/wakeamp.json
```

The example binds to `127.0.0.1:8088` and uses a manually controlled clock. Its state directory is excluded from source control by convention.

## HTTP workflow

Submit a structured observation:

```sh
curl -sS -X POST http://127.0.0.1:8088/v1/observations \
  -H 'content-type: application/json' \
  --data '{"agent":"leaf-a","local_port":"Et1","chassis":{"subtype":7,"value":"leaf-b"},"port":{"subtype":5,"value":"Ethernet9"},"ttl":30000000000,"sequence":1,"received_at":"2026-11-30T08:00:00Z"}'
```

Submit the reverse observation from `leaf-b`, then query `/v1/links`. The resulting link changes from `single-sided` to `bilateral`; every result includes the source keys, receive time, deadline, sequence, and optional frame digest that justified the state.

Raw frames use `POST /v1/frames` with a base64-encoded Ethernet II LLDP frame. Mandatory chassis, port and TTL TLVs are validated. Unknown TLVs are retained in the observation rather than interpreted as topology.

Useful endpoints:

- `GET /v1/neighbors` returns the generation-bound observation snapshot.
- `GET /v1/links` returns the current derived physical-link view.
- `GET /v1/diff?from=<generation>` compares a retained view with the current view.
- `GET /v1/statistics` returns neighbor and physical-link counts bound to one generation.
- `GET /v1/links/<id>/explanation` lists the evidence, missing direction, and contradictions behind one link.
- `GET /v1/maintenance` reports the configured retention and the links currently held in the `maintenance` state.
- `POST /v1/batches` atomically applies several observe/withdraw events.
- `POST /v1/clock/advance` advances the configured manual clock and expires due evidence.
- `POST /v1/snapshot` writes an atomic state snapshot.
- `GET /v1/verify` compares online reconciliation with the independent cold implementation.
- `GET /v1/audit` returns field-level invariant violations and the independent comparison report.

## Planned maintenance retention

A link that is **bilateral** (both directed endpoint pairs agree) can be given a planned-maintenance retention window. Enable it with `maintenance_retention` in the config (a Go duration such as `"10m"`, a bare number of seconds such as `"600"`, or a nanosecond JSON number; `maintenance_hold`/`maintenance_window`/`maintenance_retention_seconds` are accepted aliases), or in code via `wakeamp.Options{MaintenanceRetention: 10 * time.Minute}` (the `MaintenanceHold`, `MaintenanceWindow`, `MaintenanceGrace`, `MaintenanceTTL`, `MaintenanceDuration`, `Retention`, `RetentionDuration` and `HoldDuration` option spellings are aliases). Zero (the default) keeps the historical behavior: a TTL expiry removes the link from the derived view immediately.

When the evidence TTL of a confirmed link expires while retention is enabled, the original link is **kept with the same link id and evidence** and projected in the new `maintenance` state (`GET /v1/links` shows `state:"maintenance"` plus `maintenance_until`). Move detection treats this same-id continuation as the original link, so the TTL-only transition is never reported as a new move or candidate.

The retention window is anchored to the **persisted TTL deadline** (`deadline + retention`), not to the time the expiry is processed or the process restarts. Therefore reopening the state directory never restarts the retention duration; a hold whose absolute end has passed is deleted on recovery.

Lifecycle rules:

- **Bidirectional refresh inside the window** (new observations for both directions with fresh TTLs) replaces the held evidence with live evidence and the link returns to `bilateral`; the maintenance deadline is cleared. A refresh of only one direction leaves the link in maintenance until the other direction refreshes or the window ends.
- **Window elapses without a bidirectional refresh** → the link is deleted from the view.
- **TTL=0 observation or an explicit withdrawal** for either port terminates the hold immediately: the withdrawn direction no longer justifies evidence, so the retained link is removed at once.
- **Deleting the device/port from the inventory** (removing the agent from `Inventory.Agents`, or otherwise making the port unresolvable) ends the hold immediately; the agent is reported in `unknown_agents`. `Service.SetInventory` applies a new inventory at runtime.
- The online projection and the independent cold reconciler (`verify.ColdReconcileWithOptions` / `Service.Verify` / `Service.Audit`) implement the same rules, so the audit and oracle checks stay green for maintenance views.

## State and recovery

`state.Store` appends one checksummed JSON line per committed batch and fsyncs before publishing the new neighbor snapshot. A truncated final line is ignored on recovery. Snapshots are replaced through a temporary file. v1 observation material is read through `state.ImportV1`; only its confirmed prefix is admitted, and remaining TTL is calculated against the original receive deadline.

The production hook interface exists to let an embedding process observe durable boundaries. WakeAmp itself uses no fault trigger, environment switch, hidden route, or network scanner. Controlled stops and corrupt tails used for author verification live outside this directory.

## Correctness model

- A local source is `(agent, canonical local port)`; an old sequence cannot revive a newer withdrawal.
- A remote endpoint is `(LLDP chassis subtype/value, port subtype/value)`.
- A physical link is bilateral only when both directed endpoint pairs agree.
- More than one local endpoint claiming the same remote endpoint is conflicted rather than silently chosen.
- Expiry removes evidence from derived topology; snapshots keep the terminal status so a restart cannot resurrect it.
- A bilateral link whose TTL expires inside a configured maintenance retention window is retained as the same link in `maintenance` state; the window is anchored to the persisted TTL deadline and is never restarted by a reopen. TTL=0/withdrawal or inventory removal ends the hold immediately; a bidirectional refresh restores `bilateral`; only a window expiry without refresh deletes the link.
- Every API result is tied to a neighbor generation. Diff requests never mix rows from separate generations.

## Repository layout

- `packet`: Ethernet/LLDP and v1 observation codecs.
- `neighbor`: authoritative observation table and lifecycle.
- `topology`: online link reconciliation and view diffs.
- `expiry`: clocks and deadline scheduling.
- `state`: journal, snapshots, batch commit and v1 import.
- `api`: HTTP contracts.
- `verify`: independent cold reconciliation and invariant comparison.
- `cmd/wakeamp`: process assembly only.
