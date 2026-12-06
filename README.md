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
- `GET /v1/logical-links` returns physical LLDP members grouped into logical aggregation links (see below).
- `GET /v1/diff?from=<generation>` compares a retained view with the current view.
- `GET /v1/statistics` returns neighbor and physical-link counts bound to one generation.
- `GET /v1/links/<id>/explanation` lists the evidence, missing direction, and contradictions behind one link.
- `POST /v1/batches` atomically applies several observe/withdraw events.
- `POST /v1/clock/advance` advances the configured manual clock and expires due evidence.
- `POST /v1/snapshot` writes an atomic state snapshot.
- `GET /v1/verify` compares online reconciliation with the independent cold implementation.
- `GET /v1/audit` returns field-level invariant violations and the independent comparison report.

## State and recovery

`state.Store` appends one checksummed JSON line per committed batch and fsyncs before publishing the new neighbor snapshot. A truncated final line is ignored on recovery. Snapshots are replaced through a temporary file. v1 observation material is read through `state.ImportV1`; only its confirmed prefix is admitted, and remaining TTL is calculated against the original receive deadline.

The production hook interface exists to let an embedding process observe durable boundaries. WakeAmp itself uses no fault trigger, environment switch, hidden route, or network scanner. Controlled stops and corrupt tails used for author verification live outside this directory.

## Correctness model

- A local source is `(agent, canonical local port)`; an old sequence cannot revive a newer withdrawal.
- A remote endpoint is `(LLDP chassis subtype/value, port subtype/value)`.
- A physical link is bilateral only when both directed endpoint pairs agree.
- More than one local endpoint claiming the same remote endpoint is conflicted rather than silently chosen.
- Expiry removes evidence from derived topology; snapshots keep the terminal status so a restart cannot resurrect it.
- Every API result is tied to a neighbor generation. Diff requests never mix rows from separate generations.

## Logical aggregation links

`GET /v1/logical-links` (and `topology.View.LogicalLinks`) projects the physical view into logical lines for LLDP members that carry one consistent aggregation identifier (`aggregation_id`, decoded from the WakeAmp organization TLV).

- **Evidence is preserved per physical member.** Each `LogicalLink` lists its `members` (the stable physical `link_id`, endpoints, state, confidence and the member's own `evidence`) and a flattened `evidence` array containing every source observation. The physical `/v1/links` view remains the authoritative layer; aggregation never rewrites it.
- **Consistent identifiers form one logical line.** Members whose advertised aggregation identifiers agree on a single label are grouped under a stable `log-<hash>` identity derived only from that label. The identity does not depend on the current member set, so removing a member leaves the logical line and every healthy member's physical `link_id` unchanged.
- **Degradation is monotonic.** The logical state is the conservative rollup of its members: it is `bilateral` only when every member is bilateral; any single-sided member makes the logical link `single-sided` with `degraded: true` and confidence equal to the weakest member. Healthy siblings can never supply the missing direction or promote the group.
- **End-point conflicts are reported, never resolved by picking a side.** If one member's two ends advertise different aggregation identifiers, the member is emitted as its own `conflicted` logical link with empty `aggregation_id` and a `conflicts` record listing both sides' identifiers and sources. It is not folded into either label group.

## Repository layout

- `packet`: Ethernet/LLDP and v1 observation codecs.
- `neighbor`: authoritative observation table and lifecycle.
- `topology`: online link reconciliation, logical aggregation projection and view diffs.
- `expiry`: clocks and deadline scheduling.
- `state`: journal, snapshots, batch commit and v1 import.
- `api`: HTTP contracts.
- `verify`: independent cold reconciliation and invariant comparison.
- `cmd/wakeamp`: process assembly only.
