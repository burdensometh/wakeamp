package topology

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

func (v View) CSV() ([]byte, error) {
	var buffer bytes.Buffer
	writer := csv.NewWriter(&buffer)
	rows := [][]string{{
		"link_id", "a_chassis", "a_port", "b_chassis", "b_port",
		"state", "confidence", "aggregation_id", "evidence_count", "reasons",
	}}
	for _, link := range v.Links {
		rows = append(rows, []string{
			link.ID,
			link.A.Chassis,
			link.A.Port,
			link.B.Chassis,
			link.B.Port,
			string(link.State),
			strconv.Itoa(link.Confidence),
			link.AggregationID,
			strconv.Itoa(len(link.Evidence)),
			strings.Join(link.Reasons, ";"),
		})
	}
	for _, row := range rows {
		if err := writer.Write(row); err != nil {
			return nil, err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func quoteDOT(value string) string {
	value = strings.ReplaceAll(value, "\\", "\\\\")
	value = strings.ReplaceAll(value, "\"", "\\\"")
	return "\"" + value + "\""
}

func (v View) DOT() string {
	var buffer strings.Builder
	buffer.WriteString("graph wakeamp {\n")
	buffer.WriteString("  graph [overlap=false];\n")
	buffer.WriteString("  node [shape=box];\n")
	links := append([]Link(nil), v.Links...)
	SortLinks(links)
	nodes := map[string]Endpoint{}
	for _, link := range links {
		nodes[link.A.Key()] = link.A
		nodes[link.B.Key()] = link.B
	}
	keys := make([]string, 0, len(nodes))
	for key := range nodes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		endpoint := nodes[key]
		label := endpoint.Chassis + "\n" + endpoint.Port
		buffer.WriteString("  ")
		buffer.WriteString(quoteDOT(key))
		buffer.WriteString(" [label=")
		buffer.WriteString(quoteDOT(label))
		buffer.WriteString("];\n")
	}
	for _, link := range links {
		style := "dashed"
		color := "#777777"
		switch link.State {
		case Bilateral:
			style = "solid"
			color = "#16803a"
		case Maintenance:
			style = "dashed"
			color = "#b54708"
		case Conflicted:
			style = "bold"
			color = "#b42318"
		}
		label := fmt.Sprintf("%s %d%%", link.ID, link.Confidence)
		if link.AggregationID != "" {
			label += " agg=" + link.AggregationID
		}
		buffer.WriteString("  ")
		buffer.WriteString(quoteDOT(link.A.Key()))
		buffer.WriteString(" -- ")
		buffer.WriteString(quoteDOT(link.B.Key()))
		buffer.WriteString(" [label=")
		buffer.WriteString(quoteDOT(label))
		buffer.WriteString(", style=")
		buffer.WriteString(style)
		buffer.WriteString(", color=")
		buffer.WriteString(quoteDOT(color))
		buffer.WriteString("];\n")
	}
	buffer.WriteString("}\n")
	return buffer.String()
}
