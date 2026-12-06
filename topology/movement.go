package topology

import (
	"sort"
	"time"
)

type MoveState string

const (
	MoveCandidate MoveState = "candidate"
	MoveConfirmed MoveState = "confirmed"
	MoveConflict  MoveState = "conflict"
)

type Move struct {
	RemoteEndpoint string    `json:"remote_endpoint"`
	FromLink       string    `json:"from_link,omitempty"`
	ToLink         string    `json:"to_link,omitempty"`
	State          MoveState `json:"state"`
	At             time.Time `json:"at"`
	Reasons        []string  `json:"reasons"`
}

func remoteEvidence(view View) map[string][]Link {
	out := map[string][]Link{}
	for _, link := range view.Links {
		for _, evidence := range link.Evidence {
			remote := evidence.Remote.Key()
			found := false
			for _, existing := range out[remote] {
				if existing.ID == link.ID {
					found = true
					break
				}
			}
			if !found {
				out[remote] = append(out[remote], link)
			}
		}
	}
	return out
}

func trustedLink(links []Link) (Link, bool) {
	var trusted []Link
	for _, link := range links {
		if link.State == Bilateral {
			trusted = append(trusted, link)
		}
	}
	if len(trusted) != 1 {
		return Link{}, false
	}
	return trusted[0], true
}

// maintenanceContinuation returns the unique Maintenance link that preserves
// the identity of a previously trusted bilateral link across a TTL maintenance
// hold. Such a link is the original link retained in maintenance state, not a
// new location claim, so move detection must not report it as a move.
func maintenanceContinuation(links []Link, oldLinkID string) (Link, bool) {
	var found Link
	count := 0
	for _, link := range links {
		if link.ID == oldLinkID && link.State == Maintenance {
			found = link
			count++
		}
	}
	if count != 1 {
		return Link{}, false
	}
	return found, true
}

// DetectMoves compares two complete topology generations. A move is confirmed
// only when exactly one old and one new bilateral link claim the endpoint.
// Single-sided new evidence remains a candidate and competing new claims remain
// a conflict; neither condition silently deletes the old trusted link.
func DetectMoves(before, after View) []Move {
	oldByRemote := remoteEvidence(before)
	newByRemote := remoteEvidence(after)
	keys := map[string]struct{}{}
	for key := range oldByRemote {
		keys[key] = struct{}{}
	}
	for key := range newByRemote {
		keys[key] = struct{}{}
	}
	var remotes []string
	for key := range keys {
		remotes = append(remotes, key)
	}
	sort.Strings(remotes)
	var moves []Move
	for _, remote := range remotes {
		oldTrusted, oldOK := trustedLink(oldByRemote[remote])
		newTrusted, newOK := trustedLink(newByRemote[remote])
		if oldOK && newOK && oldTrusted.ID == newTrusted.ID {
			continue
		}
		// A TTL maintenance hold retains the original bilateral link under the
		// same id in Maintenance state. That is the original link kept alive,
		// not a new location claim, so it must not be reported as a move. A
		// different link with fresh unique bilateral confirmation is still a
		// genuine move and falls through to the confirmed branch.
		if oldOK {
			if _, retained := maintenanceContinuation(newByRemote[remote], oldTrusted.ID); retained {
				if !newOK || newTrusted.ID == oldTrusted.ID {
					continue
				}
			}
		}
		move := Move{RemoteEndpoint: remote, At: after.At}
		if oldOK {
			move.FromLink = oldTrusted.ID
		}
		if newOK {
			move.ToLink = newTrusted.ID
		}
		newClaims := newByRemote[remote]
		switch {
		case len(newClaims) > 1 && !newOK:
			move.State = MoveConflict
			move.Reasons = append(move.Reasons, "multiple current links claim the remote endpoint")
		case oldOK && newOK:
			move.State = MoveConfirmed
			move.Reasons = append(move.Reasons, "old and new generations each have one bilateral link")
		case oldOK && len(newClaims) > 0:
			move.State = MoveCandidate
			move.ToLink = newClaims[0].ID
			move.Reasons = append(move.Reasons, "new location lacks a unique bilateral confirmation")
		case !oldOK && newOK:
			continue
		default:
			continue
		}
		moves = append(moves, move)
	}
	return moves
}
