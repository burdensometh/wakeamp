package wakeamp

import (
	"fmt"
	"sort"
	"strings"
	"wakeamp/state"
	"wakeamp/topology"
)

// ConflictCandidate describes one remote endpoint currently observed from more
// than one local endpoint, i.e. a conflict eligible for a human adjudication.
type ConflictCandidate struct {
	RemoteKey string                 `json:"remote_key"`
	Claims    []topology.RemoteClaim `json:"claims"`
}

// AdjudicationCandidates returns the live conflicts an operator may rule on.
// Only remote endpoints claimed by at least two distinct local endpoints are
// included.
func (s *Service) AdjudicationCandidates() []ConflictCandidate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := s.table.Snapshot(s.clock.Now())
	claimants := topology.RemoteClaimants(snap, s.inventory)
	var keys []string
	for key, claims := range claimants {
		locals := map[string]struct{}{}
		for _, claim := range claims {
			locals[claim.Local.Key()] = struct{}{}
		}
		if len(locals) > 1 {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	out := make([]ConflictCandidate, 0, len(keys))
	for _, key := range keys {
		out = append(out, ConflictCandidate{RemoteKey: key, Claims: claimants[key]})
	}
	return out
}

// RecordAdjudication records a human ruling for one conflict. The winner and
// loser must both be live claims of the same remote endpoint and must be
// distinct local endpoints; the ruling cannot invent a side that is not part
// of the current conflict evidence. The ruling is journaled and survives a
// restart, but is derived as invalidated once either side changes.
func (s *Service) RecordAdjudication(remoteKey, winnerSource, loserSource, operator, note string) (topology.Adjudication, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	remoteKey = strings.TrimSpace(remoteKey)
	winnerSource = strings.ToLower(strings.TrimSpace(winnerSource))
	loserSource = strings.ToLower(strings.TrimSpace(loserSource))
	operator = strings.TrimSpace(operator)
	if remoteKey == "" || winnerSource == "" || loserSource == "" {
		return topology.Adjudication{}, fmt.Errorf("remote key, winner source and loser source are all required")
	}
	if winnerSource == loserSource {
		return topology.Adjudication{}, fmt.Errorf("winner and loser must be different local endpoints")
	}
	if operator == "" {
		return topology.Adjudication{}, fmt.Errorf("operator is required for an adjudication")
	}
	snap := s.table.Snapshot(s.clock.Now())
	claimants := topology.RemoteClaimants(snap, s.inventory)
	claims, ok := claimants[remoteKey]
	if !ok {
		return topology.Adjudication{}, fmt.Errorf("remote endpoint %s has no live conflict evidence", remoteKey)
	}
	var winner, loser *topology.RemoteClaim
	locals := map[string]struct{}{}
	for i := range claims {
		claim := claims[i]
		locals[claim.Local.Key()] = struct{}{}
		if claim.Source == winnerSource {
			winner = &claims[i]
		}
		if claim.Source == loserSource {
			loser = &claims[i]
		}
	}
	if len(locals) < 2 {
		return topology.Adjudication{}, fmt.Errorf("remote endpoint %s is not observed from multiple local endpoints", remoteKey)
	}
	if winner == nil {
		return topology.Adjudication{}, fmt.Errorf("winner %s is not current conflict evidence for %s", winnerSource, remoteKey)
	}
	if loser == nil {
		return topology.Adjudication{}, fmt.Errorf("loser %s is not current conflict evidence for %s", loserSource, remoteKey)
	}
	if winner.Local.Key() == loser.Local.Key() {
		return topology.Adjudication{}, fmt.Errorf("winner and loser resolve to the same local endpoint")
	}
	ruling := topology.Adjudication{
		ID:           topology.AdjudicationID(remoteKey, winnerSource, loserSource, winner.Sequence, loser.Sequence),
		Remote:       winner.Remote,
		WinnerSource: winnerSource,
		WinnerSeq:    winner.Sequence,
		LoserSource:  loserSource,
		LoserSeq:     loser.Sequence,
		Operator:     operator,
		Note:         note,
		RecordedAt:   s.clock.Now(),
		Generation:   snap.Generation,
	}
	for _, existing := range s.adjudications {
		if existing.ID == ruling.ID {
			// Idempotent replay of the same ruling; never duplicate it.
			return existing, nil
		}
	}
	record := ruling.Stored()
	event := state.Event{Kind: state.Adjudicate, Adjudication: &record, At: ruling.RecordedAt}
	batch := state.Batch{ID: ruling.ID, Events: []state.Event{event}, CommittedAt: ruling.RecordedAt}
	if _, err := s.store.Commit(s.table, batch); err != nil {
		return topology.Adjudication{}, err
	}
	s.adjudications = append(s.adjudications, ruling)
	s.rememberView()
	return ruling, nil
}

// AdjudicationStatuses returns every recorded ruling with its derived status
// against the current snapshot. Invalidated rulings remain listed; they are
// never deleted.
func (s *Service) AdjudicationStatuses() []topology.AdjudicationStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := s.table.Snapshot(s.clock.Now())
	statuses := topology.EvaluateAdjudicationsForAudit(s.adjudications, snap, s.inventory)
	out := make([]topology.AdjudicationStatus, 0, len(statuses))
	for _, status := range statuses {
		out = append(out, status)
	}
	sort.Slice(out, func(i, j int) bool {
		left := out[i].Adjudication.Remote.Key()
		right := out[j].Adjudication.Remote.Key()
		if left != right {
			return left < right
		}
		return out[i].Adjudication.ID < out[j].Adjudication.ID
	})
	return out
}
