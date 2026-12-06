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

// trustedLink returns the unique bilateral link. A pending-confirmation link
// (mirror-only evidence) is deliberately not trusted, so a mirror can keep an
// old location visible but can never confirm a move on its own.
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
