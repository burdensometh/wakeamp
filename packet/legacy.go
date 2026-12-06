package packet

import (
	"encoding/json"
	"fmt"
	"time"
)

// LegacyObservationV1 is the on-disk v1 observation row. It carried only port
// TEXT: the LLDP port subtype was not recorded. Newer readers may populate the
// optional subtype fields when a legacy document happens to carry them; old
// files simply leave them zero.
type LegacyObservationV1 struct {
	Agent                string `json:"agent"`
	Local                string `json:"local"`
	RemoteChassis        string `json:"remote_chassis"`
	RemotePort           string `json:"remote_port"`
	RemoteChassisSubtype uint8  `json:"remote_chassis_subtype,omitempty"`
	RemotePortSubtype    uint8  `json:"remote_port_subtype,omitempty"`
	TTLSeconds           int64  `json:"ttl_seconds"`
	Sequence             uint64 `json:"sequence"`
	ReceivedUnix         int64  `json:"received_unix"`
}

// LegacyRecord is one decoded v1 row with explicit subtype knowledge. A zero
// Subtype on Chassis/Port means the old document did not record it; callers
// must run evidence-based migration instead of assuming a convention.
type LegacyRecord struct {
	Index                int    `json:"index"`
	Agent                string `json:"agent"`
	Local                string `json:"local"`
	RemoteChassis        string `json:"remote_chassis"`
	RemotePort           string `json:"remote_port"`
	RemoteChassisSubtype uint8  `json:"remote_chassis_subtype,omitempty"`
	RemotePortSubtype    uint8  `json:"remote_port_subtype,omitempty"`
	TTLSeconds           int64  `json:"ttl_seconds"`
	Sequence             uint64 `json:"sequence"`
	ReceivedUnix         int64  `json:"received_unix"`
}

func (r LegacyRecord) ChassisIdentity() Identity {
	return Identity{Subtype: r.RemoteChassisSubtype, Value: r.RemoteChassis}
}

func (r LegacyRecord) PortIdentity() Identity {
	return Identity{Subtype: r.RemotePortSubtype, Value: r.RemotePort}
}

func (r LegacyRecord) ReceivedAt() time.Time {
	return time.Unix(r.ReceivedUnix, 0).UTC()
}

func (r LegacyRecord) TTL() time.Duration {
	return time.Duration(r.TTLSeconds) * time.Second
}

// DecodeLegacyRecords parses a v1 observation array without assigning missing
// subtypes. It is the entry point for identity migration: unresolved rows are
// reviewed against evidence and marked pending rather than guessed.
func DecodeLegacyRecords(data []byte) ([]LegacyRecord, error) {
	var rows []LegacyObservationV1
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, err
	}
	out := make([]LegacyRecord, len(rows))
	for n, row := range rows {
		out[n] = LegacyRecord{
			Index:                n,
			Agent:                row.Agent,
			Local:                row.Local,
			RemoteChassis:        row.RemoteChassis,
			RemotePort:           row.RemotePort,
			RemoteChassisSubtype: row.RemoteChassisSubtype,
			RemotePortSubtype:    row.RemotePortSubtype,
			TTLSeconds:           row.TTLSeconds,
			Sequence:             row.Sequence,
			ReceivedUnix:         row.ReceivedUnix,
		}
	}
	return out, nil
}

// DecodeLegacyV1 decodes a v1 observation array into validated Observations.
// Rows that lack subtype fields receive the historical v1 convention
// (chassis subtype 7 = chassis name, port subtype 5 = interface name), matching
// the original codec. New migration code should use DecodeLegacyRecords plus
// evidence resolution so unknown subtypes are never silently assumed.
func DecodeLegacyV1(data []byte) ([]Observation, error) {
	records, err := DecodeLegacyRecords(data)
	if err != nil {
		return nil, err
	}
	out := make([]Observation, 0, len(records))
	for _, row := range records {
		chassisSubtype := row.RemoteChassisSubtype
		if chassisSubtype == 0 {
			chassisSubtype = 7
		}
		portSubtype := row.RemotePortSubtype
		if portSubtype == 0 {
			portSubtype = 5
		}
		o := Observation{
			Agent:      row.Agent,
			LocalPort:  CanonicalPort(row.Local),
			Chassis:    Identity{Subtype: chassisSubtype, Value: row.RemoteChassis},
			Port:       Identity{Subtype: portSubtype, Value: row.RemotePort},
			TTL:        row.TTL(),
			Sequence:   row.Sequence,
			ReceivedAt: row.ReceivedAt(),
		}
		o.Aliases = CanonicalAliases(row.Local)
		if err := o.Validate(); err != nil {
			return nil, fmt.Errorf("legacy row %d: %w", row.Index, err)
		}
		out = append(out, o)
	}
	return out, nil
}

func EncodeLegacyV1(observations []Observation) ([]byte, error) {
	rows := make([]LegacyObservationV1, 0, len(observations))
	for _, o := range observations {
		rows = append(rows, LegacyObservationV1{
			Agent:                o.Agent,
			Local:                o.LocalPort,
			RemoteChassis:        o.Chassis.Value,
			RemotePort:           o.Port.Value,
			RemoteChassisSubtype: o.Chassis.Subtype,
			RemotePortSubtype:    o.Port.Subtype,
			TTLSeconds:           int64(o.TTL / time.Second),
			Sequence:             o.Sequence,
			ReceivedUnix:         o.ReceivedAt.Unix(),
		})
	}
	return json.MarshalIndent(rows, "", "  ")
}
