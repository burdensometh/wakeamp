package state

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

type LegacyV1 struct {
	Confirmed    int             `json:"confirmed"`
	Observations json.RawMessage `json:"observations"`
	SavedAt      int64           `json:"saved_at"`
}

// ImportV1 consumes only the confirmed prefix. Remaining rows are preserved as
// unconfirmed history by the caller and never become live state.
func ImportV1(path string, t *neighbor.Table, restoreAt time.Time) (int, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	var doc LegacyV1
	if err := json.Unmarshal(raw, &doc); err != nil {
		return 0, err
	}
	rows, err := packet.DecodeLegacyV1(doc.Observations)
	if err != nil {
		return 0, err
	}
	if doc.Confirmed < 0 || doc.Confirmed > len(rows) {
		return 0, fmt.Errorf("invalid confirmed watermark")
	}
	snap := t.Snapshot(restoreAt)
	staged := neighbor.NewTable()
	if err := staged.Restore(snap); err != nil {
		return 0, err
	}
	for _, o := range rows[:doc.Confirmed] {
		deadline := o.ReceivedAt.Add(o.TTL)
		if !restoreAt.Before(deadline) {
			continue
		}
		o.TTL = deadline.Sub(restoreAt)
		o.ReceivedAt = restoreAt
		if _, err := staged.Apply(o); err != nil {
			return 0, err
		}
	}
	if err := t.Restore(staged.Snapshot(restoreAt)); err != nil {
		return 0, err
	}
	return doc.Confirmed, nil
}
