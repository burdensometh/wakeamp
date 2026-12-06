package packet

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrTruncated       = errors.New("truncated LLDP frame")
	ErrMissingChassis  = errors.New("missing chassis id")
	ErrMissingPort     = errors.New("missing port id")
	ErrMissingTTL      = errors.New("missing ttl")
	ErrDuplicateTLV    = errors.New("duplicate mandatory TLV")
	ErrInvalidTLVOrder = errors.New("mandatory TLVs out of order")
	ErrInvalidIdentity = errors.New("invalid identity")
)

// Identity keeps the LLDP subtype because identical bytes in two namespaces
// do not name the same chassis or port.
type Identity struct {
	Subtype uint8  `json:"subtype"`
	Value   string `json:"value"`
}

func (i Identity) Canonical() string {
	return fmt.Sprintf("%d:%s", i.Subtype, strings.ToLower(strings.TrimSpace(i.Value)))
}

func (i Identity) Validate() error {
	if i.Subtype == 0 || strings.TrimSpace(i.Value) == "" {
		return ErrInvalidIdentity
	}
	return nil
}

// Authority classifies how far a source may be trusted. A primary source owns
// the switch's live port assignments. A read-only mirror may supplement the
// same switch's evidence but cannot displace a live primary claim.
type Authority string

const (
	AuthorityPrimary Authority = "primary"
	AuthorityMirror  Authority = "mirror"
)

// Normalized maps an omitted authority to primary so existing callers keep
// their original semantics.
func (a Authority) Normalized() Authority {
	if a == "" {
		return AuthorityPrimary
	}
	return a
}

func (a Authority) Validate() error {
	switch a.Normalized() {
	case AuthorityPrimary, AuthorityMirror:
		return nil
	default:
		return fmt.Errorf("unknown source authority %q", string(a))
	}
}

type Observation struct {
	Agent           string           `json:"agent"`
	LocalPort       string           `json:"local_port"`
	Chassis         Identity         `json:"chassis"`
	Port            Identity         `json:"port"`
	TTL             time.Duration    `json:"ttl"`
	Sequence        uint64           `json:"sequence"`
	ReceivedAt      time.Time        `json:"received_at"`
	Authority       Authority        `json:"authority,omitempty"`
	SystemName      string           `json:"system_name,omitempty"`
	PortDescription string           `json:"port_description,omitempty"`
	AggregationID   string           `json:"aggregation_id,omitempty"`
	Aliases         []string         `json:"aliases,omitempty"`
	UnknownTLVs     map[uint8][]byte `json:"unknown_tlvs,omitempty"`
	FrameDigest     string           `json:"frame_digest,omitempty"`
}

func (o Observation) Validate() error {
	if strings.TrimSpace(o.Agent) == "" || strings.TrimSpace(o.LocalPort) == "" {
		return fmt.Errorf("agent and local port required: %w", ErrInvalidIdentity)
	}
	if err := o.Chassis.Validate(); err != nil {
		return err
	}
	if err := o.Port.Validate(); err != nil {
		return err
	}
	if o.TTL < 0 {
		return fmt.Errorf("negative ttl")
	}
	return o.Authority.Validate()
}

func (o Observation) RemoteKey() string {
	return o.Chassis.Canonical() + "/" + o.Port.Canonical()
}

func (o Observation) SourceKey() string {
	return strings.ToLower(strings.TrimSpace(o.Agent)) + "/" + CanonicalPort(o.LocalPort)
}

func CanonicalPort(value string) string {
	v := strings.ToLower(strings.TrimSpace(value))
	v = strings.TrimPrefix(v, "interface ")
	v = strings.TrimPrefix(v, "ifname:")
	v = strings.ReplaceAll(v, " ", "")
	return v
}

func CanonicalAliases(values ...string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, raw := range values {
		v := CanonicalPort(raw)
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func EncodeIdentityValue(i Identity) ([]byte, error) {
	if err := i.Validate(); err != nil {
		return nil, err
	}
	if i.Subtype == 4 || i.Subtype == 3 {
		clean := strings.ReplaceAll(strings.ReplaceAll(i.Value, ":", ""), "-", "")
		if len(clean)%2 == 0 {
			if b, err := hex.DecodeString(clean); err == nil {
				return b, nil
			}
		}
	}
	return []byte(i.Value), nil
}

func DecodeIdentityValue(subtype uint8, raw []byte) Identity {
	if subtype == 4 || subtype == 3 {
		parts := make([]string, len(raw))
		for n, b := range raw {
			parts[n] = fmt.Sprintf("%02x", b)
		}
		return Identity{Subtype: subtype, Value: strings.Join(parts, ":")}
	}
	return Identity{Subtype: subtype, Value: string(raw)}
}
