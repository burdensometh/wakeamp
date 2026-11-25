package neighbor

import (
	"sort"
	"strings"
	"time"
)

type Query struct {
	Agent       string
	Remote      string
	Status      Status
	Aggregation string
	DueBefore   time.Time
	ActiveOnly  bool
}

func (q Query) Match(entry Entry, at time.Time) bool {
	if q.Agent != "" && !strings.EqualFold(q.Agent, entry.Observation.Agent) {
		return false
	}
	if q.Remote != "" && !strings.Contains(entry.Observation.RemoteKey(), strings.ToLower(q.Remote)) {
		return false
	}
	if q.Status != "" && entry.Status != q.Status {
		return false
	}
	if q.Aggregation != "" && entry.Observation.AggregationID != q.Aggregation {
		return false
	}
	if !q.DueBefore.IsZero() && entry.Deadline.After(q.DueBefore) {
		return false
	}
	if q.ActiveOnly && !entry.ActiveAt(at) {
		return false
	}
	return true
}

func (s Snapshot) Query(q Query) []Entry {
	out := make([]Entry, 0)
	for _, entry := range s.Entries {
		if q.Match(entry, s.At) {
			out = append(out, entry)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Key() < out[j].Key()
	})
	return out
}

type Statistics struct {
	Generation       uint64         `json:"generation"`
	Total            int            `json:"total"`
	Active           int            `json:"active"`
	Withdrawn        int            `json:"withdrawn"`
	Expired          int            `json:"expired"`
	Agents           map[string]int `json:"agents"`
	RemoteEndpoints  int            `json:"remote_endpoints"`
	DuplicateRemotes int            `json:"duplicate_remotes"`
	NextDeadline     *time.Time     `json:"next_deadline,omitempty"`
}

func (s Snapshot) Statistics() Statistics {
	stats := Statistics{
		Generation: s.Generation,
		Total:      len(s.Entries),
		Agents:     map[string]int{},
	}
	remoteSources := map[string]map[string]struct{}{}
	for _, entry := range s.Entries {
		stats.Agents[entry.Observation.Agent]++
		switch entry.Status {
		case Active:
			if entry.ActiveAt(s.At) {
				stats.Active++
				deadline := entry.Deadline
				if stats.NextDeadline == nil || deadline.Before(*stats.NextDeadline) {
					stats.NextDeadline = &deadline
				}
			} else {
				stats.Expired++
			}
		case Withdrawn:
			stats.Withdrawn++
		case Expired:
			stats.Expired++
		}
		if remoteSources[entry.Observation.RemoteKey()] == nil {
			remoteSources[entry.Observation.RemoteKey()] = map[string]struct{}{}
		}
		remoteSources[entry.Observation.RemoteKey()][entry.Key()] = struct{}{}
	}
	stats.RemoteEndpoints = len(remoteSources)
	for _, sources := range remoteSources {
		if len(sources) > 1 {
			stats.DuplicateRemotes++
		}
	}
	return stats
}

type RemoteClaim struct {
	Remote  string   `json:"remote"`
	Sources []string `json:"sources"`
}

func (s Snapshot) ConflictingRemoteClaims() []RemoteClaim {
	claims := map[string][]string{}
	for _, entry := range s.ActiveEntries() {
		remote := entry.Observation.RemoteKey()
		claims[remote] = append(claims[remote], entry.Key())
	}
	var out []RemoteClaim
	for remote, sources := range claims {
		if len(sources) < 2 {
			continue
		}
		sort.Strings(sources)
		out = append(out, RemoteClaim{Remote: remote, Sources: sources})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Remote < out[j].Remote
	})
	return out
}
