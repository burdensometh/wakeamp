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
- `GET /v1/conflicts` lists the remote endpoints currently observed from more than one local endpoint.
- `GET /v1/adjudications` lists every recorded human ruling with its derived status.
- `POST /v1/adjudications` records a human ruling for one conflict.
- `POST /v1/batches` atomically applies several observe/withdraw events.
- `POST /v1/clock/advance` advances the configured manual clock and expires due evidence.
- `POST /v1/snapshot` writes an atomic state snapshot.
- `GET /v1/verify` compares online reconciliation with the independent cold implementation.
- `GET /v1/audit` returns field-level invariant violations and the independent comparison report.

## Human adjudications

When one remote endpoint is observed simultaneously from two local ports, the
derived links are `conflicted` rather than silently chosen. An operator may
record an adjudication through `POST /v1/adjudications`, choosing exactly one
side of the **current** conflict evidence:

```sh
curl -sS -X POST http://127.0.0.1:8088/v1/adjudications \
  -H 'content-type: application/json' \
  --data '{"remote_key":"7:leaf-b/ethernet9","winner_source":"leaf-a/ethernet1","loser_source":"leaf-c/ethernet7","operator":"noc-ana","note":"cable audit 42"}'
```

The contract is:

- The winner and loser must both be live claims of the same remote endpoint and
  resolve to different local endpoints; a ruling cannot invent a side that is
  not part of the current conflict evidence.
- The winner link loses the multi-port conflict marking; the ruled-against link
  becomes `suppressed`. Its evidence is retained and marked
  (`evidence[].suppressed`), never deleted, and is still shown in the link
  explanation. An unnamed third claimant keeps the remote `conflicted`.
- The ruling pins both sides to their observation source and sequence. A
  higher-sequence observation on either side, a changed remote endpoint, or the
  expiry/withdrawal of either side invalidates it automatically and the
  conflict reopens. Invalidated rulings stay listed in `GET /v1/adjudications`
  with a reason; they are never removed.
- Rulings are journaled as `adjudicate` events. On restart they are replayed and
  re-evaluated against the recovered evidence, so a ruling that still applies
  (including its operator and note) is retained while a stale one is reported as
  invalidated. The online and independent cold reconciliations apply the same
  adjudication rules, so `/v1/verify` and `/v1/audit` remain authoritative.

## State and recovery

`state.Store` appends one checksummed JSON line per committed batch and fsyncs before publishing the new neighbor snapshot. A truncated final line is ignored on recovery. Snapshots are replaced through a temporary file. v1 observation material is read through `state.ImportV1`; only its confirmed prefix is admitted, and remaining TTL is calculated against the original receive deadline.

The production hook interface exists to let an embedding process observe durable boundaries. WakeAmp itself uses no fault trigger, environment switch, hidden route, or network scanner. Controlled stops and corrupt tails used for author verification live outside this directory.

## Correctness model

- A local source is `(agent, canonical local port)`; an old sequence cannot revive a newer withdrawal.
- A remote endpoint is `(LLDP chassis subtype/value, port subtype/value)`.
- A physical link is bilateral only when both directed endpoint pairs agree.
- More than one local endpoint claiming the same remote endpoint is conflicted rather than silently chosen.
- A human adjudication may resolve a conflict by selecting one live claimant; the losing evidence is retained as `suppressed`, and a higher-sequence observation on either side reopens the conflict automatically.
- Expiry removes evidence from derived topology; snapshots keep the terminal status so a restart cannot resurrect it.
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
