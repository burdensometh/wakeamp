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
- `POST /v1/batches` atomically applies several observe/withdraw events.
- `POST /v1/clock/advance` advances the configured manual clock and expires due evidence.
- `POST /v1/snapshot` writes an atomic state snapshot.
- `GET /v1/verify` compares online reconciliation with the independent cold implementation.
- `GET /v1/audit` returns field-level invariant violations and the independent comparison report.
- `POST /v1/migrations/legacy` opens a text-only v1 snapshot (`{"path":"..."}`), resolves LLDP subtypes from evidence, admits mapped confirmed rows, and returns the continuity diff.
- `GET /v1/migrations` returns the most recent legacy migration report.

## State and recovery

`state.Store` appends one checksummed JSON line per committed batch and fsyncs before publishing the new neighbor snapshot. A truncated final line is ignored on recovery. Snapshots are replaced through a temporary file. v1 observation material is read through `state.ImportV1` (or the evidence-reviewed `state.ImportV1Detailed` / `Service.MigrateLegacyFile`); only its confirmed prefix is admitted, mapped rows carry an evidenced LLDP subtype, unresolved rows are reported pending-confirmation, and remaining TTL is calculated against the original receive deadline. See "Identity migration from text-only v1 snapshots" below.

The production hook interface exists to let an embedding process observe durable boundaries. WakeAmp itself uses no fault trigger, environment switch, hidden route, or network scanner. Controlled stops and corrupt tails used for author verification live outside this directory.

## Correctness model

- A local source is `(agent, canonical local port)`; an old sequence cannot revive a newer withdrawal.
- A remote endpoint is `(LLDP chassis subtype/value, port subtype/value)`. The topology endpoint key includes the port subtype (`<port-subtype>:<canonical-port-text>`); equal port text in different subtype namespaces (for example interface-name `5` versus locally-assigned `7`) are distinct endpoints and can never collide.
- A reciprocal observation binds an observer-local port to the LLDP port identity its peer reports; the binding is applied only when exactly one subtype is evidenced. Missing or contradictory evidence leaves the endpoint in the text-only namespace.
- A physical link is bilateral only when both directed endpoint pairs agree.
- More than one local endpoint claiming the same remote endpoint is conflicted rather than silently chosen.
- Expiry removes evidence from derived topology; snapshots keep the terminal status so a restart cannot resurrect it.
- Every API result is tied to a neighbor generation. Diff requests never mix rows from separate generations.

## Identity migration from text-only v1 snapshots

Older v1 material (`examples/legacy-v1.json`, read by `state.ImportV1` / `state.LoadLegacyV1`) recorded only port text and no LLDP port subtype. The upgraded identity therefore migrates evidence-first instead of assuming a subtype:

1. The old document still opens: `packet.DecodeLegacyRecords` preserves every row with zero subtype where the format omitted it.
2. `topology.ResolveLegacyRecords` (and the `POST /v1/migrations/legacy` service flow) maps a row to the new identity only when evidence uniquely determines the port (and chassis) subtype: explicit `remote_port_subtype`/`remote_chassis_subtype` fields in the document, a matching typed observation already recovered from the journal/snapshot, or an operator-declared `inventory.agents.<name>.port_ids` entry.
3. Rows with no evidence, or with contradictory subtype candidates for the same text, are returned with `status: "pending-confirmation"` and a reason (`legacy-port-subtype-unknown` / `legacy-port-subtype-ambiguous`); they are not admitted to the authoritative table and no subtype is chosen for them.
4. Mapped rows inside the `confirmed` prefix are admitted with the original receive deadline (remaining TTL is recomputed against the restore time) and committed through the normal checksummed batch journal.
5. Continuity: `topology.PlanMigration` correlates each old text-scheme link with the new subtype-qualified links by its unordered text signature. Exactly one new link per signature produces an alias; `topology.DiffContinuity` / `topology.DiffWithAliases` render that pair as one annotated `changed` entry (`migration.legacy_id` → `migration.new_id`) instead of a removed plus added pair. A signature that splits into several subtype identities is listed under `plan.pending` and stays out of the alias map.

`topology.ProjectLegacy` projects an upgraded view back onto the historical text-only key formula so old and new views can be compared on equal footing; link ids of the upgraded scheme are SHA-256 prefixes of the subtype-qualified endpoint keys (`lnk-<16 hex chars>`).

## Repository layout

- `packet`: Ethernet/LLDP and v1 observation codecs.
- `neighbor`: authoritative observation table and lifecycle.
- `topology`: online link reconciliation and view diffs.
- `expiry`: clocks and deadline scheduling.
- `state`: journal, snapshots, batch commit and v1 import.
- `api`: HTTP contracts.
- `verify`: independent cold reconciliation and invariant comparison.
- `cmd/wakeamp`: process assembly only.
