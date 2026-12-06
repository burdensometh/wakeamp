package topology

import (
	"sort"
	"time"
	"wakeamp/neighbor"
)

type MoveState string

const (
	// MoveCandidate means a location has live single-sided evidence but no
	// bilateral confirmation yet. Reverse evidence is outstanding; any old
	// bilateral link is retained and marked pending.
	MoveCandidate MoveState = "candidate"
	// MoveConfirmed means exactly one bilateral link owns the remote endpoint
	// and the previous owner has departed (expired, withdrawn, or downgraded
	// to a non-authoritative claim).
	MoveConfirmed MoveState = "confirmed"
	// MoveConflict means more than one source claims the remote endpoint and
	// the claim cannot be reduced without discarding evidence.
	MoveConflict MoveState = "conflict"
)

// MoveEnd records how the evidence for the departed location ended. It keeps
// natural TTL expiry distinct from an explicit withdrawal.
type MoveEnd string

const (
	EndExpired   MoveEnd = "expired"
	EndWithdrawn MoveEnd = "withdrawn"
	EndMixed     MoveEnd = "mixed"
)

type Move struct {
	RemoteEndpoint string    `json:"remote_endpoint"`
	FromLink       string    `json:"from_link,omitempty"`
	ToLink         string    `json:"to_link,omitempty"`
	State          MoveState `json:"state"`
	At             time.Time `json:"at"`
	// OldEnded is set when a confirmed move's departed claim has no live
	// evidence left. Empty means the old claim is still live or its ending
	// could not be observed from the views supplied.
	OldEnded MoveEnd  `json:"old_ended,omitempty"`
	Reasons  []string `json:"reasons"`
}

// remoteEvidence groups every link that carries a live claim from one local
// port to the same remote endpoint.
func remoteEvidence(view View) map[string][]Link {
	out := map[string][]Link{}
	for _, link := range view.Links {
		seen := map[string]struct{}{}
		for _, evidence := range link.Evidence {
			remote := evidence.Remote.Key()
			if _, ok := seen[remote]; ok {
				continue
			}
			seen[remote] = struct{}{}
			out[remote] = append(out[remote], link)
		}
	}
	return out
}

// linkLocal returns the endpoint of link that is not remote.
func linkLocal(link Link, remote string) (Endpoint, bool) {
	if link.A.Key() == remote {
		return link.B, true
	}
	if link.B.Key() == remote {
		return link.A, true
	}
	return Endpoint{}, false
}

type remoteClaims struct {
	links      []Link
	bilateral  []Link
	single     []Link
	conflicted []Link
}

func classifyClaims(links []Link) remoteClaims {
	claims := remoteClaims{}
	seen := map[string]struct{}{}
	for _, link := range links {
		if _, ok := seen[link.ID]; ok {
			continue
		}
		seen[link.ID] = struct{}{}
		claims.links = append(claims.links, link)
		switch link.State {
		case Bilateral:
			claims.bilateral = append(claims.bilateral, link)
		case Conflicted:
			claims.conflicted = append(claims.conflicted, link)
		case SingleSided:
			claims.single = append(claims.single, link)
		}
	}
	sort.Slice(claims.links, func(i, j int) bool { return claims.links[i].ID < claims.links[j].ID })
	sort.Slice(claims.bilateral, func(i, j int) bool { return claims.bilateral[i].ID < claims.bilateral[j].ID })
	sort.Slice(claims.conflicted, func(i, j int) bool { return claims.conflicted[i].ID < claims.conflicted[j].ID })
	sort.Slice(claims.single, func(i, j int) bool { return claims.single[i].ID < claims.single[j].ID })
	return claims
}

// authority returns the single bilateral claim, if the generation has exactly
// one. Two or more bilateral claims are a conflict, not an authority.
func (c remoteClaims) authority() (Link, bool) {
	if len(c.bilateral) != 1 || len(c.conflicted) > 0 {
		return Link{}, false
	}
	return c.bilateral[0], true
}

// singlesByLocal returns one single-sided claim per local port, excluding the
// given local port and any port the caller marks stale.
func (c remoteClaims) singlesByLocal(remote, exclude string, stale func(string) bool) map[string]Link {
	out := map[string]Link{}
	for _, link := range c.single {
		local, ok := linkLocal(link, remote)
		if !ok || local.Key() == exclude {
			continue
		}
		if stale != nil && stale(local.Key()) {
			continue
		}
		if _, ok := out[local.Key()]; ok {
			continue
		}
		out[local.Key()] = link
	}
	return out
}

func (c remoteClaims) hasLocal(remote, local string) bool {
	for _, link := range c.links {
		if l, ok := linkLocal(link, remote); ok && l.Key() == local {
			return true
		}
	}
	return false
}

func (c remoteClaims) localOf(id, remote string) (Endpoint, bool) {
	for _, link := range c.links {
		if link.ID == id {
			return linkLocal(link, remote)
		}
	}
	return Endpoint{}, false
}

func (c remoteClaims) identical(other remoteClaims) bool {
	if len(c.bilateral) != len(other.bilateral) || len(c.conflicted) != len(other.conflicted) {
		return false
	}
	ids := map[string]struct{}{}
	for _, link := range c.links {
		ids[link.ID] = struct{}{}
	}
	for _, link := range append(append([]Link{}, other.bilateral...), other.conflicted...) {
		if _, ok := ids[link.ID]; !ok {
			return false
		}
	}
	return true
}

// DetectMoves compares two complete topology generations without history.
// It recognizes candidate, confirmed, and conflict moves. Because it cannot
// know which local ports already departed, a single-sided refresh from a port
// that moved away earlier is indistinguishable from a new claim; callers that
// need that guarantee must use Tracker.
func DetectMoves(before, after View) []Move {
	return DetectMovesWith(before, after, nil)
}

// DetectMovesWith is DetectMoves plus a map from evidence source key to how
// that source ended ("expired" or "withdrawn"). Unknown sources are live.
func DetectMovesWith(before, after View, ends map[string]string) []Move {
	return detectMoveSet(remoteEvidence(before), remoteEvidence(after), after.At, ends, nil)
}

func detectMoveSet(beforeClaims, afterClaims map[string][]Link, at time.Time, ends map[string]string, stale func(remote, local string) bool) []Move {
	keys := map[string]struct{}{}
	for key := range beforeClaims {
		keys[key] = struct{}{}
	}
	for key := range afterClaims {
		keys[key] = struct{}{}
	}
	remotes := make([]string, 0, len(keys))
	for key := range keys {
		remotes = append(remotes, key)
	}
	sort.Strings(remotes)
	var moves []Move
	for _, remote := range remotes {
		beforeState := classifyClaims(beforeClaims[remote])
		afterState := classifyClaims(afterClaims[remote])
		var isStale func(string) bool
		if stale != nil {
			isStale = func(local string) bool { return stale(remote, local) }
		}
		move, ok := decideMove(remote, beforeState, afterState, at, isStale)
		if !ok {
			continue
		}
		annotateEnd(&move, beforeState, ends)
		moves = append(moves, move)
	}
	return moves
}

func decideMove(remote string, before, after remoteClaims, at time.Time, stale func(string) bool) (Move, bool) {
	move := Move{RemoteEndpoint: remote, At: at}
	beforeAuthority, beforeOK := before.authority()
	if beforeOK {
		move.FromLink = beforeAuthority.ID
	}

	// Source conflicts dominate. More than one bilateral claim, or any claim
	// the reconciliation could not reduce to one link, cannot be ordered.
	if len(after.bilateral) > 1 || len(after.conflicted) > 0 {
		if before.identical(after) {
			return Move{}, false
		}
		move.State = MoveConflict
		if len(after.bilateral) > 1 {
			move.Reasons = append(move.Reasons, "multiple bilateral claims name the remote endpoint")
		}
		if len(after.conflicted) > 0 {
			move.Reasons = append(move.Reasons, "live sources cannot be reduced to one physical link")
		}
		return move, true
	}

	if afterAuthority, afterOK := after.authority(); afterOK {
		authorityLocal, _ := linkLocal(afterAuthority, remote)
		challengers := after.singlesByLocal(remote, authorityLocal.Key(), stale)
		switch {
		case beforeOK && beforeAuthority.ID != afterAuthority.ID:
			// A new bilateral claim replaced the old authority. This is the
			// completed move; any leftover single-sided claim at another port
			// is a further move starting, not a reason to undo this one.
			move.State = MoveConfirmed
			move.FromLink = beforeAuthority.ID
			move.ToLink = afterAuthority.ID
			move.Reasons = append(move.Reasons, "a new bilateral claim replaced the previous authority")
			if len(challengers) > 1 {
				move.Reasons = append(move.Reasons, "multiple single-sided claims follow the completed move")
			}
			return move, true

		case beforeOK && beforeAuthority.ID == afterAuthority.ID:
			// Same authority. A fresh single-sided claim elsewhere means a
			// move is starting; keep the authority and await reverse evidence.
			switch len(challengers) {
			case 0:
				return Move{}, false
			case 1:
				for _, link := range challengers {
					move.ToLink = link.ID
				}
				move.State = MoveCandidate
				move.Reasons = append(move.Reasons, "single-sided claim at another local port awaits reverse evidence")
				return move, true
			default:
				move.State = MoveConflict
				move.Reasons = append(move.Reasons, "multiple single-sided claims await reverse evidence")
				return move, true
			}

		case !beforeOK:
			// No authority before. The link is a move only if a claim at a
			// different local port departed; otherwise it merely matured to
			// bilateral in place.
			if departed, ok := departedSingle(before, after, remote, authorityLocal.Key(), stale); ok {
				move.FromLink = departed.ID
				move.ToLink = afterAuthority.ID
				move.State = MoveConfirmed
				move.Reasons = append(move.Reasons, "awaiting claim gained reverse evidence while the old claim departed")
				return move, true
			}
			return Move{}, false
		}
	}

	// No bilateral authority after.
	if len(after.conflicted) > 0 {
		if before.identical(after) {
			return Move{}, false
		}
		move.State = MoveConflict
		move.Reasons = append(move.Reasons, "live sources cannot be reduced to one physical link")
		return move, true
	}

	if beforeOK {
		oldLocal, _ := linkLocal(beforeAuthority, remote)
		challengers := after.singlesByLocal(remote, oldLocal.Key(), stale)
		switch len(challengers) {
		case 0:
			// The old authority ended with no claim elsewhere. Natural expiry
			// or explicit withdrawal; a link removal, not a move.
			return Move{}, false
		case 1:
			for _, link := range challengers {
				move.ToLink = link.ID
			}
			move.State = MoveCandidate
			move.Reasons = append(move.Reasons, "new location lacks a unique bilateral confirmation")
			return move, true
		default:
			move.State = MoveConflict
			move.Reasons = append(move.Reasons, "multiple current links claim the remote endpoint")
			return move, true
		}
	}

	// No authority before or after. Several distinct single-sided claimants
	// cannot be reduced.
	locals := after.singlesByLocal(remote, "", stale)
	if len(locals) > 1 {
		if before.identical(after) {
			return Move{}, false
		}
		move.State = MoveConflict
		move.Reasons = append(move.Reasons, "multiple current links claim the remote endpoint")
		return move, true
	}
	return Move{}, false
}

// departedSingle names a single-sided before claim at a local port other than
// the after authority that is absent from the after generation.
func departedSingle(before, after remoteClaims, remote, authorityLocal string, stale func(string) bool) (Link, bool) {
	var candidates []Link
	for _, link := range before.single {
		local, ok := linkLocal(link, remote)
		if !ok || local.Key() == authorityLocal {
			continue
		}
		if stale != nil && stale(local.Key()) {
			continue
		}
		if after.hasLocal(remote, local.Key()) {
			continue
		}
		candidates = append(candidates, link)
	}
	if len(candidates) != 1 {
		return Link{}, false
	}
	return candidates[0], true
}

func annotateEnd(move *Move, before remoteClaims, ends map[string]string) {
	if move.FromLink == "" || len(ends) == 0 {
		return
	}
	var from *Link
	for i := range before.links {
		if before.links[i].ID == move.FromLink {
			from = &before.links[i]
			break
		}
	}
	if from == nil {
		return
	}
	reasons := map[string]int{}
	total := 0
	for _, evidence := range from.Evidence {
		reason, ok := ends[evidence.Source]
		if !ok {
			continue
		}
		reasons[reason]++
		total++
	}
	if total == 0 {
		return
	}
	switch {
	case len(reasons) == 1 && reasons["expired"] > 0:
		move.OldEnded = EndExpired
		move.Reasons = append(move.Reasons, "old evidence expired naturally")
	case len(reasons) == 1 && reasons["withdrawn"] > 0:
		move.OldEnded = EndWithdrawn
		move.Reasons = append(move.Reasons, "old evidence was explicitly withdrawn")
	default:
		move.OldEnded = EndMixed
		move.Reasons = append(move.Reasons, "old evidence ended by mixed expiry and withdrawal")
	}
	sort.Strings(move.Reasons)
}

// DetectMovesInSnapshots reconciles two neighbor snapshots and records how
// departed evidence ended from the terminal status of the later snapshot.
func DetectMovesInSnapshots(before, after neighbor.Snapshot, inventory Inventory) []Move {
	return DetectMovesWith(Reconcile(before, inventory), Reconcile(after, inventory), TerminalEnds(after))
}

// TerminalEnds classifies inactive entries in a snapshot by source key so a
// move can explain whether old evidence expired or was withdrawn.
func TerminalEnds(s neighbor.Snapshot) map[string]string {
	ends := map[string]string{}
	for _, entry := range s.Entries {
		switch entry.Status {
		case neighbor.Expired:
			ends[entry.Key()] = "expired"
		case neighbor.Withdrawn:
			ends[entry.Key()] = "withdrawn"
		}
	}
	return ends
}
