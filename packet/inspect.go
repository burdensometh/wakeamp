package packet

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

type TLVDetail struct {
	Index        int    `json:"index"`
	Type         uint8  `json:"type"`
	Name         string `json:"name"`
	Length       int    `json:"length"`
	ValueHex     string `json:"value_hex"`
	ValueDisplay string `json:"value_display,omitempty"`
	Mandatory    bool   `json:"mandatory"`
	Recognized   bool   `json:"recognized"`
}

type FrameInspection struct {
	Ethernet      bool        `json:"ethernet"`
	Destination   string      `json:"destination,omitempty"`
	Source        string      `json:"source,omitempty"`
	EtherType     uint16      `json:"ether_type,omitempty"`
	TLVs          []TLVDetail `json:"tlvs"`
	EndFound      bool        `json:"end_found"`
	MandatorySeen []string    `json:"mandatory_seen"`
	Warnings      []string    `json:"warnings,omitempty"`
}

func tlvName(typ uint8) string {
	switch typ {
	case tlvEnd:
		return "end"
	case tlvChassis:
		return "chassis-id"
	case tlvPort:
		return "port-id"
	case tlvTTL:
		return "ttl"
	case tlvPortDescription:
		return "port-description"
	case tlvSystemName:
		return "system-name"
	case tlvOrg:
		return "organizationally-specific"
	default:
		return fmt.Sprintf("type-%d", typ)
	}
}

func macString(value []byte) string {
	parts := make([]string, len(value))
	for i, b := range value {
		parts[i] = fmt.Sprintf("%02x", b)
	}
	return strings.Join(parts, ":")
}

func displayTLV(tlv TLV) string {
	switch tlv.Type {
	case tlvChassis, tlvPort:
		if len(tlv.Value) < 1 {
			return ""
		}
		return DecodeIdentityValue(tlv.Value[0], tlv.Value[1:]).Canonical()
	case tlvTTL:
		if len(tlv.Value) == 2 {
			return fmt.Sprintf("%ds", binary.BigEndian.Uint16(tlv.Value))
		}
	case tlvPortDescription, tlvSystemName:
		return string(tlv.Value)
	case tlvOrg:
		if len(tlv.Value) >= 4 {
			return fmt.Sprintf("oui=%s subtype=%d payload=%s",
				hex.EncodeToString(tlv.Value[:3]),
				tlv.Value[3],
				hex.EncodeToString(tlv.Value[4:]),
			)
		}
	}
	return ""
}

func Inspect(frame []byte) (FrameInspection, error) {
	inspection := FrameInspection{}
	payload := frame
	if len(frame) >= 14 {
		inspection.Ethernet = true
		inspection.Destination = macString(frame[:6])
		inspection.Source = macString(frame[6:12])
		inspection.EtherType = binary.BigEndian.Uint16(frame[12:14])
		if inspection.EtherType == 0x88cc {
			payload = frame[14:]
		} else {
			inspection.Warnings = append(inspection.Warnings,
				fmt.Sprintf("unexpected ether type 0x%04x", inspection.EtherType),
			)
		}
	}
	tlvs, err := parseTLVs(payload)
	if err != nil {
		return inspection, err
	}
	mandatory := map[uint8]int{}
	order := make([]uint8, 0, 3)
	for index, tlv := range tlvs {
		detail := TLVDetail{
			Index:        index,
			Type:         tlv.Type,
			Name:         tlvName(tlv.Type),
			Length:       len(tlv.Value),
			ValueHex:     hex.EncodeToString(tlv.Value),
			ValueDisplay: displayTLV(tlv),
			Mandatory:    tlv.Type >= tlvChassis && tlv.Type <= tlvTTL,
			Recognized:   tlv.Type <= tlvSystemName || tlv.Type == tlvOrg,
		}
		inspection.TLVs = append(inspection.TLVs, detail)
		if detail.Mandatory {
			mandatory[tlv.Type]++
			order = append(order, tlv.Type)
		}
		if tlv.Type == tlvEnd {
			inspection.EndFound = true
		}
	}
	for _, typ := range []uint8{tlvChassis, tlvPort, tlvTTL} {
		if mandatory[typ] > 0 {
			inspection.MandatorySeen = append(inspection.MandatorySeen, tlvName(typ))
		}
		if mandatory[typ] == 0 {
			inspection.Warnings = append(inspection.Warnings, "missing "+tlvName(typ))
		}
		if mandatory[typ] > 1 {
			inspection.Warnings = append(inspection.Warnings, "duplicate "+tlvName(typ))
		}
	}
	if len(order) >= 3 && (order[0] != tlvChassis || order[1] != tlvPort || order[2] != tlvTTL) {
		inspection.Warnings = append(inspection.Warnings, "mandatory TLVs are out of order")
	}
	if !inspection.EndFound {
		inspection.Warnings = append(inspection.Warnings, "end TLV not found")
	}
	sort.Strings(inspection.Warnings)
	return inspection, nil
}
