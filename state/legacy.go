package state

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/topology"
)

type LegacyV1 struct {
	Confirmed    int             `json:"confirmed"`
	Observations json.RawMessage `json:"observations"`
	SavedAt      int64           `json:"saved_at"`
}

// LoadLegacyV1 reads a v1 snapshot document and decodes its text-only rows.
// Missing LLDP subtypes stay zero on the returned records; callers resolve
// them with topology.ResolveLegacyRecords before admitting anything.
func LoadLegacyV1(path string) (*LegacyV1, []packet.LegacyRecord, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	var doc LegacyV1
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, nil, err
	}
	records, err := packet.DecodeLegacyRecords(doc.Observations)
	if err != nil {
		return nil, nil, err
	}
	return &doc, records, nil
}

// LegacyImportReport summarizes an evidence-driven v1 import.
type LegacyImportReport struct {
	Path        string                      `json:"path"`
	Confirmed   int                         `json:"confirmed"`
	Total       int                         `json:"total"`
	Admitted    int                         `json:"admitted"`
	Expired     int                         `json:"expired"`
	Resolutions []topology.LegacyResolution `json:"resolutions"`
	Pending     []topology.LegacyResolution `json:"pending,omitempty"`
}

// ImportV1 consumes only the confirmed prefix of a v1 snapshot. Rows are
// mapped to the subtype-qualified identity only when evidence (typed entries
// already in the table, explicit subtype fields in the document, or the
// optional inventory's port-id declarations) uniquely determines the LLDP
// port subtype; unresolved rows are skipped and reported as pending by
// ImportV1Detailed. The returned count is the confirmed watermark, preserving
// the historical contract. Remaining TTL is calculated against the original
// receive deadline. The optional inventory argument is accepted for
// evidence-backed imports and may be omitted for the table-only path.
func ImportV1(path string, t *neighbor.Table, restoreAt time.Time, inventories ...topology.Inventory) (int, error) {
	var inventory topology.Inventory
	if len(inventories) > 0 {
		inventory = inventories[0]
	}
	report, err := ImportV1Detailed(path, t, restoreAt, inventory)
	if err != nil {
		return 0, err
	}
	return report.Confirmed, nil
}

// ImportV1Detailed performs the same confirmed-prefix import but returns the
// full per-row resolution report. The optional inventory supplies operator
// port-id evidence for legacy rows that have no correlated table entry.
func ImportV1Detailed(path string, t *neighbor.Table, restoreAt time.Time, inventory topology.Inventory) (LegacyImportReport, error) {
	doc, records, err := LoadLegacyV1(path)
	if err != nil {
		return LegacyImportReport{}, err
	}
	if doc.Confirmed < 0 || doc.Confirmed > len(records) {
		return LegacyImportReport{}, fmt.Errorf("invalid confirmed watermark")
	}
	report := LegacyImportReport{Path: path, Confirmed: doc.Confirmed, Total: len(records)}

	base := t.Snapshot(restoreAt)
	resolutions := topology.ResolveLegacyRecords(records, base, inventory)
	report.Resolutions = resolutions

	staged := neighbor.NewTable()
	if err := staged.Restore(base); err != nil {
		return report, err
	}
	for _, row := range records[:doc.Confirmed] {
		res := resolutions[row.Index]
		if res.Status != topology.MigrationMapped {
			report.Pending = append(report.Pending, res)
			continue
		}
		deadline := row.ReceivedAt().Add(row.TTL())
		if !restoreAt.Before(deadline) {
			report.Expired++
			continue
		}
		o := packet.Observation{
			Agent:      row.Agent,
			LocalPort:  packet.CanonicalPort(row.Local),
			Chassis:    res.Chassis,
			Port:       res.Port,
			TTL:        deadline.Sub(restoreAt),
			Sequence:   row.Sequence,
			ReceivedAt: restoreAt,
			Aliases:    packet.CanonicalAliases(row.Local),
		}
		if err := o.Validate(); err != nil {
			return report, fmt.Errorf("legacy row %d: %w", row.Index, err)
		}
		if _, err := staged.Apply(o); err != nil {
			return report, fmt.Errorf("legacy row %d: %w", row.Index, err)
		}
		report.Admitted++
	}
	if err := t.Restore(staged.Snapshot(restoreAt)); err != nil {
		return report, err
	}
	return report, nil
}
