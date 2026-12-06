package topology

import (
	"sort"
	"strings"
	"sync"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

// MoveTracker holds the one piece of state a pair of generations cannot
// provide: which local port currently owns a remote endpoint, and which local
// ports have already departed it. Anchoring on the owner rather than the
// immediately previous generation lets a move be recognized even when the
// departed direction expired or was withdrawn a generation or more before the
// new location confirmed. A later single-sided claim from a departed port is
// a delayed refresh of the old location, not a fresh move.
type MoveTracker struct {
	mu        sync.Mutex
	owner     map[string]ownerState // remote -> current authoritative location
	departed  map[string]map[string]struct{}
	conflicts map[string]string // remote -> signature of last reported conflict
	reported  map[string]string // remote -> signature of last reported move
}

type ownerState struct {
	endpoint Endpoint
	linkID   string
}

func NewMoveTracker() *MoveTracker {
	return &MoveTracker{
		owner:     map[string]ownerState{},
		departed:  map[string]map[string]struct{}{},
		conflicts: map[string]string{},
		reported:  map[string]string{},
	}
}

// Departed returns the local ports the tracker believes have left remote.
func (t *MoveTracker) Departed(remote string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0, len(t.departed[remote]))
	for local := range t.departed[remote] {
		out = append(out, local)
	}
	sort.Strings(out)
	return out
}

// StaleFunc is the predicate ReconcileWith expects: it reports whether a local
// port has already departed a remote endpoint.
func (t *MoveTracker) StaleFunc() func(remote, local string) bool {
	return func(remote, local string) bool {
		t.mu.Lock()
		defer t.mu.Unlock()
		return t.departedLocked(remote, local)
	}
}

// ReconcileSnapshot applies the tracker's staleness rule to a snapshot.
func (t *MoveTracker) ReconcileSnapshot(snapshot neighbor.Snapshot, inventory Inventory) View {
	return ReconcileWith(snapshot, inventory, t.StaleFunc())
}

// Detect seeds from before if necessary, then advances the tracker to after.
func (t *MoveTracker) Detect(before, after View, ends map[string]string) []Move {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.seedLocked(before)
	return t.processLocked(after, ends)
}

// Observe advances the tracker to view and returns the moves it implies.
func (t *MoveTracker) Observe(view View, ends map[string]string) []Move {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.processLocked(view, ends)
}

func (t *MoveTracker) seedLocked(view View) {
	for remote, claims := range remoteEvidence(view) {
		if _, ok := t.owner[remote]; ok {
			continue
		}
		state := classifyClaims(claims)
		if authority, ok := state.authority(); ok {
			if local, ok := linkLocal(authority, remote); ok {
				t.owner[remote] = ownerState{endpoint: local, linkID: authority.ID}
			}
		}
	}
}

func (t *MoveTracker) processLocked(view View, ends map[string]string) []Move {
	groups := remoteEvidence(view)
	remotes := make([]string, 0, len(groups))
	for remote := range groups {
		remotes = append(remotes, remote)
	}
	sort.Strings(remotes)
	var moves []Move
	for _, remote := range remotes {
		state := classifyClaims(groups[remote])
		move, ok := t.decide(remote, state, view.At, ends)
		if !ok {
			// The situation resolved (or never was a transition). Forget the
			// last report so a genuine re-start later is not suppressed.
			delete(t.reported, remote)
			continue
		}
		// Report only transitions: a candidate that persists across many
		// generations while reverse evidence is awaited is one move, not a
		// stream of duplicates.
		sig := string(move.State) + ":" + move.FromLink + ">" + move.ToLink
		if t.reported[remote] == sig && move.State != MoveConfirmed {
			continue
		}
		t.reported[remote] = sig
		moves = append(moves, move)
	}
	return moves
}

func (t *MoveTracker) decide(remote string, claims remoteClaims, at time.Time, ends map[string]string) (Move, bool) {
	if len(claims.bilateral) > 1 || len(claims.conflicted) > 0 {
		sig := conflictSignature(claims)
		if t.conflicts[remote] == sig {
			return Move{}, false
		}
		t.conflicts[remote] = sig
		if len(claims.bilateral) > 1 {
			return Move{RemoteEndpoint: remote, At: at, State: MoveConflict,
				Reasons: []string{"multiple bilateral claims name the remote endpoint"}}, true
		}
		return Move{RemoteEndpoint: remote, At: at, State: MoveConflict,
			Reasons: []string{"live sources cannot be reduced to one physical link"}}, true
	}
	delete(t.conflicts, remote)

	if authority, ok := claims.authority(); ok {
		authorityLocal, _ := linkLocal(authority, remote)
		previous, hadOwner := t.owner[remote]
		if hadOwner && previous.endpoint.Key() == authorityLocal.Key() {
			// Same owner: refresh the stored link id and clear any departure
			// record for it in case it briefly dropped out.
			t.owner[remote] = ownerState{endpoint: authorityLocal, linkID: authority.ID}
			t.removeDepartedLocked(remote, authorityLocal.Key())
			// A single-sided claim at another, not-yet-departed port is a
			// fresh move starting. The bilateral authority stays in place
			// (pending) while reverse evidence is awaited.
			challengers := claims.singlesByLocal(remote, authorityLocal.Key(), t.departedLockedFor(remote))
			switch len(challengers) {
			case 1:
				for _, link := range challengers {
					return Move{
						RemoteEndpoint: remote,
						FromLink:       authority.ID,
						ToLink:         link.ID,
						State:          MoveCandidate,
						At:             at,
						Reasons:        []string{"single-sided claim at another local port awaits reverse evidence"},
					}, true
				}
			case 0:
				return Move{}, false
			default:
				return Move{
					RemoteEndpoint: remote,
					FromLink:       authority.ID,
					State:          MoveConflict,
					At:             at,
					Reasons:        []string{"multiple single-sided claims await reverse evidence"},
				}, true
			}
		}
		if hadOwner {
			// A new bilateral location took over from the remembered one,
			// regardless of how many generations ago the old direction ended.
			move := Move{
				RemoteEndpoint: remote,
				FromLink:       previous.linkID,
				ToLink:         authority.ID,
				State:          MoveConfirmed,
				At:             at,
				Reasons:        []string{"a new bilateral claim replaced the remembered authority"},
			}
			move = annotateOwnerEnd(move, previous.endpoint, ends)
			t.addDepartedLocked(remote, previous.endpoint.Key())
			t.owner[remote] = ownerState{endpoint: authorityLocal, linkID: authority.ID}
			t.removeDepartedLocked(remote, authorityLocal.Key())
			return move, true
		}
		// First sighting of this endpoint: not a transition.
		t.owner[remote] = ownerState{endpoint: authorityLocal, linkID: authority.ID}
		return Move{}, false
	}

	// No bilateral authority.
	previous, hadOwner := t.owner[remote]
	if hadOwner {
		challengers := claims.singlesByLocal(remote, previous.endpoint.Key(), t.departedLockedFor(remote))
		switch len(challengers) {
		case 1:
			for _, link := range challengers {
				return Move{
					RemoteEndpoint: remote,
					FromLink:       previous.linkID,
					ToLink:         link.ID,
					State:          MoveCandidate,
					At:             at,
					Reasons:        []string{"single-sided claim at another local port awaits reverse evidence"},
				}, true
			}
		case 0:
			// The owner's own link may still be present as a downgraded
			// single-sided claim (its reverse observation expired or was
			// withdrawn). That is an ending, not a relocation.
			return Move{}, false
		default:
			return Move{
				RemoteEndpoint: remote,
				FromLink:       previous.linkID,
				State:          MoveConflict,
				At:             at,
				Reasons:        []string{"multiple single-sided claims await reverse evidence"},
			}, true
		}
	}

	// No owner yet. Several distinct single-sided claimants still cannot be
	// reduced, but there is no move transition to report.
	return Move{}, false
}

func (t *MoveTracker) departedLocked(remote, local string) bool {
	if t.departed[remote] == nil {
		return false
	}
	_, ok := t.departed[remote][local]
	return ok
}

func (t *MoveTracker) departedLockedFor(remote string) func(string) bool {
	return func(local string) bool { return t.departedLocked(remote, local) }
}

func (t *MoveTracker) addDepartedLocked(remote, local string) {
	if remote == "" || local == "" {
		return
	}
	if t.departed[remote] == nil {
		t.departed[remote] = map[string]struct{}{}
	}
	t.departed[remote][local] = struct{}{}
}

func (t *MoveTracker) removeDepartedLocked(remote, local string) {
	delete(t.departed[remote], local)
	if len(t.departed[remote]) == 0 {
		delete(t.departed, remote)
	}
}

func conflictSignature(claims remoteClaims) string {
	var ids []string
	for _, link := range claims.bilateral {
		ids = append(ids, link.ID)
	}
	for _, link := range claims.conflicted {
		ids = append(ids, link.ID)
	}
	sort.Strings(ids)
	return strings.Join(ids, "|")
}

// annotateOwnerEnd records how the departed owner's evidence ended, using the
// terminal status of its local port in the current snapshot.
func annotateOwnerEnd(move Move, departed Endpoint, ends map[string]string) Move {
	if len(ends) == 0 {
		return move
	}
	source := strings.ToLower(strings.TrimSpace(departed.Agent)) + "/" + packet.CanonicalPort(departed.Port)
	reason, ok := ends[source]
	if !ok {
		return move
	}
	switch reason {
	case "expired":
		move.OldEnded = EndExpired
		move.Reasons = append(move.Reasons, "old evidence expired naturally")
	case "withdrawn":
		move.OldEnded = EndWithdrawn
		move.Reasons = append(move.Reasons, "old evidence was explicitly withdrawn")
	}
	sort.Strings(move.Reasons)
	return move
}
