package packet

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// FrameRecord is the portable input format used by offline captures. It keeps
// capture metadata separate from LLDP bytes so the same frame can be replayed
// at a deterministic monotonic time without opening a packet socket.
type FrameRecord struct {
	Agent      string    `json:"agent"`
	LocalPort  string    `json:"local_port"`
	Sequence   uint64    `json:"sequence"`
	ReceivedAt time.Time `json:"received_at"`
	Frame      string    `json:"frame_base64"`
	Strict     bool      `json:"strict_order,omitempty"`
}

func (r FrameRecord) Validate() error {
	if r.Agent == "" {
		return errors.New("frame record agent required")
	}
	if CanonicalPort(r.LocalPort) == "" {
		return errors.New("frame record local port required")
	}
	if r.ReceivedAt.IsZero() {
		return errors.New("frame record receive time required")
	}
	if r.Frame == "" {
		return errors.New("frame record payload required")
	}
	return nil
}

func (r FrameRecord) Decode() (Observation, error) {
	if err := r.Validate(); err != nil {
		return Observation{}, err
	}
	raw, err := base64.StdEncoding.DecodeString(r.Frame)
	if err != nil {
		return Observation{}, fmt.Errorf("decode frame base64: %w", err)
	}
	return Decode(raw, DecodeOptions{
		Agent:       r.Agent,
		LocalPort:   r.LocalPort,
		Sequence:    r.Sequence,
		ReceivedAt:  r.ReceivedAt,
		StrictOrder: r.Strict,
	})
}

func NewFrameRecord(o Observation, sourceMAC [6]byte, strict bool) (FrameRecord, error) {
	frame, err := Encode(o, sourceMAC)
	if err != nil {
		return FrameRecord{}, err
	}
	return FrameRecord{
		Agent:      o.Agent,
		LocalPort:  o.LocalPort,
		Sequence:   o.Sequence,
		ReceivedAt: o.ReceivedAt,
		Frame:      base64.StdEncoding.EncodeToString(frame),
		Strict:     strict,
	}, nil
}

// ReadFrameRecords reads newline-delimited records. Blank lines are ignored;
// the first invalid line stops the import and reports its one-based number.
func ReadFrameRecords(r io.Reader) ([]FrameRecord, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var rows []FrameRecord
	for line := 1; scanner.Scan(); line++ {
		text := scanner.Bytes()
		if len(text) == 0 {
			continue
		}
		var row FrameRecord
		if err := json.Unmarshal(text, &row); err != nil {
			return nil, fmt.Errorf("frame record line %d: %w", line, err)
		}
		if err := row.Validate(); err != nil {
			return nil, fmt.Errorf("frame record line %d: %w", line, err)
		}
		rows = append(rows, row)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

func WriteFrameRecords(w io.Writer, records []FrameRecord) error {
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	for i, record := range records {
		if err := record.Validate(); err != nil {
			return fmt.Errorf("frame record %d: %w", i, err)
		}
		if err := encoder.Encode(record); err != nil {
			return err
		}
	}
	return nil
}

type RecordReport struct {
	Rows          int               `json:"rows"`
	Agents        map[string]int    `json:"agents"`
	Ports         map[string]int    `json:"ports"`
	FirstReceived time.Time         `json:"first_received"`
	LastReceived  time.Time         `json:"last_received"`
	DecodeErrors  map[string]string `json:"decode_errors,omitempty"`
}

func InspectFrameRecords(records []FrameRecord) RecordReport {
	report := RecordReport{
		Rows:         len(records),
		Agents:       map[string]int{},
		Ports:        map[string]int{},
		DecodeErrors: map[string]string{},
	}
	for i, record := range records {
		report.Agents[record.Agent]++
		report.Ports[record.Agent+"/"+CanonicalPort(record.LocalPort)]++
		if report.FirstReceived.IsZero() || record.ReceivedAt.Before(report.FirstReceived) {
			report.FirstReceived = record.ReceivedAt
		}
		if report.LastReceived.IsZero() || record.ReceivedAt.After(report.LastReceived) {
			report.LastReceived = record.ReceivedAt
		}
		if _, err := record.Decode(); err != nil {
			report.DecodeErrors[fmt.Sprintf("row-%d", i+1)] = err.Error()
		}
	}
	if len(report.DecodeErrors) == 0 {
		report.DecodeErrors = nil
	}
	return report
}
