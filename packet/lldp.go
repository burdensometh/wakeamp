package packet

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

const (
	tlvEnd             = 0
	tlvChassis         = 1
	tlvPort            = 2
	tlvTTL             = 3
	tlvPortDescription = 4
	tlvSystemName      = 5
	tlvOrg             = 127
)

var lldpDestination = [6]byte{0x01, 0x80, 0xc2, 0x00, 0x00, 0x0e}

type DecodeOptions struct {
	Agent       string
	LocalPort   string
	Sequence    uint64
	ReceivedAt  time.Time
	StrictOrder bool
}

type TLV struct {
	Type  uint8
	Value []byte
}

func parseTLVs(payload []byte) ([]TLV, error) {
	var out []TLV
	for len(payload) >= 2 {
		header := binary.BigEndian.Uint16(payload[:2])
		payload = payload[2:]
		t := uint8(header >> 9)
		length := int(header & 0x1ff)
		if length > len(payload) {
			return nil, ErrTruncated
		}
		value := append([]byte(nil), payload[:length]...)
		payload = payload[length:]
		out = append(out, TLV{Type: t, Value: value})
		if t == tlvEnd {
			return out, nil
		}
	}
	return nil, ErrTruncated
}

// Decode accepts either an Ethernet II LLDP frame or its raw TLV payload.
func Decode(frame []byte, opts DecodeOptions) (Observation, error) {
	if opts.ReceivedAt.IsZero() {
		opts.ReceivedAt = time.Now().UTC()
	}
	payload := frame
	if len(frame) >= 14 && binary.BigEndian.Uint16(frame[12:14]) == 0x88cc {
		payload = frame[14:]
	}
	tlvs, err := parseTLVs(payload)
	if err != nil {
		return Observation{}, err
	}
	o := Observation{Agent: opts.Agent, LocalPort: CanonicalPort(opts.LocalPort), Sequence: opts.Sequence, ReceivedAt: opts.ReceivedAt.UTC(), UnknownTLVs: map[uint8][]byte{}}
	seen := map[uint8]bool{}
	mandatoryOrder := []uint8{tlvChassis, tlvPort, tlvTTL}
	nextMandatory := 0
	for _, tlv := range tlvs {
		if tlv.Type >= tlvChassis && tlv.Type <= tlvTTL {
			if seen[tlv.Type] {
				return Observation{}, fmt.Errorf("type %d: %w", tlv.Type, ErrDuplicateTLV)
			}
			seen[tlv.Type] = true
			if opts.StrictOrder {
				if nextMandatory >= len(mandatoryOrder) || tlv.Type != mandatoryOrder[nextMandatory] {
					return Observation{}, ErrInvalidTLVOrder
				}
				nextMandatory++
			}
		}
		switch tlv.Type {
		case tlvEnd:
			goto done
		case tlvChassis:
			if len(tlv.Value) < 2 {
				return Observation{}, ErrInvalidIdentity
			}
			o.Chassis = DecodeIdentityValue(tlv.Value[0], tlv.Value[1:])
		case tlvPort:
			if len(tlv.Value) < 2 {
				return Observation{}, ErrInvalidIdentity
			}
			o.Port = DecodeIdentityValue(tlv.Value[0], tlv.Value[1:])
		case tlvTTL:
			if len(tlv.Value) != 2 {
				return Observation{}, fmt.Errorf("invalid ttl length")
			}
			o.TTL = time.Duration(binary.BigEndian.Uint16(tlv.Value)) * time.Second
		case tlvPortDescription:
			o.PortDescription = string(tlv.Value)
		case tlvSystemName:
			o.SystemName = string(tlv.Value)
		case tlvOrg:
			if len(tlv.Value) >= 6 && string(tlv.Value[:3]) == "WAK" && tlv.Value[3] == 1 {
				o.AggregationID = strings.TrimSpace(string(tlv.Value[4:]))
			} else {
				o.UnknownTLVs[tlv.Type] = append([]byte(nil), tlv.Value...)
			}
		default:
			o.UnknownTLVs[tlv.Type] = append([]byte(nil), tlv.Value...)
		}
	}
done:
	if !seen[tlvChassis] {
		return Observation{}, ErrMissingChassis
	}
	if !seen[tlvPort] {
		return Observation{}, ErrMissingPort
	}
	if !seen[tlvTTL] {
		return Observation{}, ErrMissingTTL
	}
	o.Aliases = CanonicalAliases(o.LocalPort, o.PortDescription)
	digest := sha256.Sum256(frame)
	o.FrameDigest = hex.EncodeToString(digest[:])
	if err := o.Validate(); err != nil {
		return Observation{}, err
	}
	return o, nil
}

func appendTLV(dst []byte, typ uint8, value []byte) ([]byte, error) {
	if len(value) > 511 {
		return nil, fmt.Errorf("tlv too long")
	}
	header := uint16(typ)<<9 | uint16(len(value))
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], header)
	dst = append(dst, b[:]...)
	dst = append(dst, value...)
	return dst, nil
}

func Encode(o Observation, sourceMAC [6]byte) ([]byte, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	payload := []byte{}
	c, err := EncodeIdentityValue(o.Chassis)
	if err != nil {
		return nil, err
	}
	p, err := EncodeIdentityValue(o.Port)
	if err != nil {
		return nil, err
	}
	payload, _ = appendTLV(payload, tlvChassis, append([]byte{o.Chassis.Subtype}, c...))
	payload, _ = appendTLV(payload, tlvPort, append([]byte{o.Port.Subtype}, p...))
	sec := o.TTL / time.Second
	if sec < 0 || sec > 65535 {
		return nil, fmt.Errorf("ttl out of range")
	}
	var ttl [2]byte
	binary.BigEndian.PutUint16(ttl[:], uint16(sec))
	payload, _ = appendTLV(payload, tlvTTL, ttl[:])
	if o.PortDescription != "" {
		payload, _ = appendTLV(payload, tlvPortDescription, []byte(o.PortDescription))
	}
	if o.SystemName != "" {
		payload, _ = appendTLV(payload, tlvSystemName, []byte(o.SystemName))
	}
	if o.AggregationID != "" {
		payload, _ = appendTLV(payload, tlvOrg, append([]byte{'W', 'A', 'K', 1}, []byte(o.AggregationID)...))
	}
	payload, _ = appendTLV(payload, tlvEnd, nil)
	frame := make([]byte, 14, 14+len(payload))
	copy(frame[:6], lldpDestination[:])
	copy(frame[6:12], sourceMAC[:])
	binary.BigEndian.PutUint16(frame[12:14], 0x88cc)
	return append(frame, payload...), nil
}
