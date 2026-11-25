package packet

import (
	"encoding/json"
	"fmt"
	"time"
)

type LegacyObservationV1 struct {
	Agent         string `json:"agent"`
	Local         string `json:"local"`
	RemoteChassis string `json:"remote_chassis"`
	RemotePort    string `json:"remote_port"`
	TTLSeconds    int64  `json:"ttl_seconds"`
	Sequence      uint64 `json:"sequence"`
	ReceivedUnix  int64  `json:"received_unix"`
}

func DecodeLegacyV1(data []byte) ([]Observation, error) {
	var rows []LegacyObservationV1
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, err
	}
	out := make([]Observation, 0, len(rows))
	for n, row := range rows {
		o := Observation{Agent: row.Agent, LocalPort: CanonicalPort(row.Local), Chassis: Identity{Subtype: 7, Value: row.RemoteChassis}, Port: Identity{Subtype: 5, Value: row.RemotePort}, TTL: time.Duration(row.TTLSeconds) * time.Second, Sequence: row.Sequence, ReceivedAt: time.Unix(row.ReceivedUnix, 0).UTC()}
		o.Aliases = CanonicalAliases(row.Local)
		if err := o.Validate(); err != nil {
			return nil, fmt.Errorf("legacy row %d: %w", n, err)
		}
		out = append(out, o)
	}
	return out, nil
}

func EncodeLegacyV1(observations []Observation) ([]byte, error) {
	rows := make([]LegacyObservationV1, 0, len(observations))
	for _, o := range observations {
		rows = append(rows, LegacyObservationV1{Agent: o.Agent, Local: o.LocalPort, RemoteChassis: o.Chassis.Value, RemotePort: o.Port.Value, TTLSeconds: int64(o.TTL / time.Second), Sequence: o.Sequence, ReceivedUnix: o.ReceivedAt.Unix()})
	}
	return json.MarshalIndent(rows, "", "  ")
}
