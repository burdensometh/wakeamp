package verify

import (
	"fmt"
	"math/rand"
	"sort"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/topology"
)

type FabricOptions struct {
	Pairs             int
	SingleSided       int
	Conflicts         int
	AggregatedMembers int
	Seed              int64
	TTL               time.Duration
	ReceivedAt        time.Time
}

type Fabric struct {
	Inventory     topology.Inventory      `json:"inventory"`
	Observations  []packet.Observation    `json:"observations"`
	Adjudications []topology.Adjudication `json:"adjudications,omitempty"`
}

func agentName(index int) string {
	return fmt.Sprintf("sw-%05d", index)
}

func portName(index int) string {
	return fmt.Sprintf("ethernet%d", index+1)
}

func observation(agent, local, remote, remotePort string, sequence uint64, ttl time.Duration, at time.Time) packet.Observation {
	return packet.Observation{
		Agent:      agent,
		LocalPort:  local,
		Chassis:    packet.Identity{Subtype: 7, Value: remote},
		Port:       packet.Identity{Subtype: 5, Value: remotePort},
		TTL:        ttl,
		Sequence:   sequence,
		ReceivedAt: at,
	}
}

func GenerateFabric(options FabricOptions) (Fabric, error) {
	if options.Pairs <= 0 {
		return Fabric{}, fmt.Errorf("pairs must be positive")
	}
	if options.SingleSided < 0 || options.SingleSided > options.Pairs {
		return Fabric{}, fmt.Errorf("single-sided count out of range")
	}
	if options.Conflicts < 0 || options.Conflicts > options.Pairs {
		return Fabric{}, fmt.Errorf("conflict count out of range")
	}
	if options.AggregatedMembers < 0 || options.AggregatedMembers > options.Pairs {
		return Fabric{}, fmt.Errorf("aggregated member count out of range")
	}
	if options.TTL <= 0 {
		options.TTL = time.Minute
	}
	if options.ReceivedAt.IsZero() {
		options.ReceivedAt = time.Unix(1_800_000_000, 0).UTC()
	}
	random := rand.New(rand.NewSource(options.Seed))
	fabric := Fabric{Inventory: topology.Inventory{Agents: map[string]topology.Agent{}}}
	for pair := 0; pair < options.Pairs; pair++ {
		left := agentName(pair * 2)
		right := agentName(pair*2 + 1)
		leftPort := portName(random.Intn(48))
		rightPort := portName(random.Intn(48))
		fabric.Inventory.Agents[left] = topology.Agent{
			Chassis: packet.Identity{Subtype: 7, Value: left},
		}
		fabric.Inventory.Agents[right] = topology.Agent{
			Chassis: packet.Identity{Subtype: 7, Value: right},
		}
		forward := observation(left, leftPort, right, rightPort, 1, options.TTL, options.ReceivedAt)
		reverse := observation(right, rightPort, left, leftPort, 1, options.TTL, options.ReceivedAt)
		if pair < options.AggregatedMembers {
			forward.AggregationID = fmt.Sprintf("bundle-%03d", pair/2)
			reverse.AggregationID = forward.AggregationID
		}
		fabric.Observations = append(fabric.Observations, forward)
		if pair >= options.SingleSided {
			fabric.Observations = append(fabric.Observations, reverse)
		}
		if pair < options.Conflicts {
			claimant := agentName(options.Pairs*2 + pair)
			fabric.Inventory.Agents[claimant] = topology.Agent{
				Chassis: packet.Identity{Subtype: 7, Value: claimant},
			}
			fabric.Observations = append(fabric.Observations,
				observation(claimant, portName(pair%48), right, rightPort, 1, options.TTL, options.ReceivedAt),
			)
		}
	}
	sort.Slice(fabric.Observations, func(i, j int) bool {
		return fabric.Observations[i].SourceKey() < fabric.Observations[j].SourceKey()
	})
	return fabric, nil
}

func (f Fabric) Snapshot(at time.Time) (neighbor.Snapshot, error) {
	table := neighbor.NewTable()
	for _, observation := range f.Observations {
		if _, err := table.Apply(observation); err != nil {
			return neighbor.Snapshot{}, err
		}
	}
	return table.Snapshot(at), nil
}

type WorkloadResult struct {
	Observations int                        `json:"observations"`
	Links        int                        `json:"links"`
	States       map[topology.LinkState]int `json:"states"`
	Mismatches   []Mismatch                 `json:"mismatches,omitempty"`
	Violations   []Violation                `json:"violations,omitempty"`
}

func RunFabric(f Fabric, at time.Time) (WorkloadResult, error) {
	snapshot, err := f.Snapshot(at)
	if err != nil {
		return WorkloadResult{}, err
	}
	online := topology.Reconcile(snapshot, f.Inventory, f.Adjudications)
	reference := ColdReconcile(snapshot, f.Inventory, f.Adjudications)
	report := Audit(snapshot, online, f.Inventory, f.Adjudications)
	result := WorkloadResult{
		Observations: len(f.Observations),
		Links:        len(online.Links),
		States:       map[topology.LinkState]int{},
		Mismatches:   Compare(online, reference),
		Violations:   report.Violations,
	}
	for _, link := range online.Links {
		result.States[link.State]++
	}
	if err := report.Error(); err != nil {
		return result, err
	}
	return result, nil
}
