package neighbor

import (
	"fmt"
	"sort"
	"strings"
	"time"
	"wakeamp/packet"
)

type Status string

const (
	Active    Status = "active"
	Withdrawn Status = "withdrawn"
	Expired   Status = "expired"
)

type Entry struct {
	Observation      packet.Observation `json:"observation"`
	Status           Status             `json:"status"`
	Deadline         time.Time          `json:"deadline"`
	UpdatedAt        time.Time          `json:"updated_at"`
	Generation       uint64             `json:"generation"`
	WithdrawalReason string             `json:"withdrawal_reason,omitempty"`
}

func (e Entry) Key() string                 { return e.Observation.SourceKey() }
func (e Entry) ActiveAt(now time.Time) bool { return e.Status == Active && now.Before(e.Deadline) }
func (e Entry) AuthorityClass() packet.Authority {
	return e.Observation.Authority.Normalized()
}
func (e Entry) IsPrimary() bool { return e.AuthorityClass() == packet.AuthorityPrimary }

type ApplyResult struct {
	Key        string `json:"key"`
	Generation uint64 `json:"generation"`
	Changed    bool   `json:"changed"`
	Ignored    bool   `json:"ignored"`
	Reason     string `json:"reason"`
	Previous   *Entry `json:"previous,omitempty"`
	Current    *Entry `json:"current,omitempty"`
}

type Snapshot struct {
	Generation uint64    `json:"generation"`
	At         time.Time `json:"at"`
	Entries    []Entry   `json:"entries"`
}

func (s Snapshot) ActiveEntries() []Entry {
	out := make([]Entry, 0, len(s.Entries))
	for _, e := range s.Entries {
		if e.ActiveAt(s.At) {
			out = append(out, e)
		}
	}
	return out
}

func (s Snapshot) Find(agent, port string) (Entry, bool) {
	key := strings.ToLower(strings.TrimSpace(agent)) + "/" + packet.CanonicalPort(port)
	i := sort.Search(len(s.Entries), func(i int) bool { return s.Entries[i].Key() >= key })
	if i < len(s.Entries) && s.Entries[i].Key() == key {
		return s.Entries[i], true
	}
	return Entry{}, false
}

func ValidateSnapshot(s Snapshot) error {
	seen := map[string]struct{}{}
	for _, e := range s.Entries {
		if err := e.Observation.Validate(); err != nil {
			return err
		}
		key := e.Key()
		if _, ok := seen[key]; ok {
			return fmt.Errorf("duplicate source %s", key)
		}
		seen[key] = struct{}{}
		if e.Generation > s.Generation {
			return fmt.Errorf("entry generation ahead of snapshot")
		}
	}
	return nil
}
