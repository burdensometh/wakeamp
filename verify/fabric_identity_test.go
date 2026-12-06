package verify

import "testing"

// TestFabricAuditWithSubtypeIdentity runs the randomized fabric workload
// (bilateral pairs, single-sided rows, dual-home conflicts and aggregated
// members) through the subtype-aware online reconciliation, the independent
// cold oracle and the field audit.
func TestFabricAuditWithSubtypeIdentity(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		f, err := GenerateFabric(FabricOptions{
			Pairs: 12, SingleSided: 4, Conflicts: 3, AggregatedMembers: 5,
			Seed: seed,
		})
		if err != nil {
			t.Fatal(err)
		}
		at := f.Observations[0].ReceivedAt
		res, err := RunFabric(f, at)
		if err != nil {
			t.Fatalf("seed %d: audit/oracle failure: %v (%#v)", seed, err, res)
		}
		if len(res.Mismatches) != 0 {
			t.Fatalf("seed %d mismatches: %#v", seed, res.Mismatches)
		}
	}
}
