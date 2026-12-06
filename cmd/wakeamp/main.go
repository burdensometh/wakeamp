package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"wakeamp"
	"wakeamp/api"
	"wakeamp/expiry"
	"wakeamp/topology"
)

// retentionValue is a config duration that accepts a Go duration string
// ("5m", "30s"), a bare integer string interpreted as seconds ("300"), or a
// JSON number interpreted as nanoseconds (the time.Duration wire convention
// used by observation TTL fields).
type retentionValue time.Duration

func (v *retentionValue) UnmarshalJSON(raw []byte) error {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		*v = 0
		return nil
	}
	if text[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return err
		}
		d, err := parseRetentionString(s)
		if err != nil {
			return err
		}
		*v = retentionValue(d)
		return nil
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err != nil {
		return err
	}
	*v = retentionValue(time.Duration(n))
	return nil
}

func (v retentionValue) Duration() time.Duration { return time.Duration(v) }

func parseRetentionString(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	if d, err := time.ParseDuration(raw); err == nil {
		return d, nil
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		// Bare integer in a string is seconds, matching the ttl_seconds style.
		return time.Duration(n) * time.Second, nil
	}
	return 0, fmt.Errorf("invalid maintenance retention %q: use a duration such as \"5m\" or a number of seconds", raw)
}

type config struct {
	Listen                      string             `json:"listen"`
	StateDir                    string             `json:"state_dir"`
	ManualTime                  string             `json:"manual_time,omitempty"`
	MaintenanceRetention        retentionValue     `json:"maintenance_retention,omitempty"`
	MaintenanceHold             retentionValue     `json:"maintenance_hold,omitempty"`
	MaintenanceWindow           retentionValue     `json:"maintenance_window,omitempty"`
	MaintenanceRetentionSeconds int64              `json:"maintenance_retention_seconds,omitempty"`
	Inventory                   topology.Inventory `json:"inventory"`
}

func (c config) maintenanceRetention() time.Duration {
	switch {
	case c.MaintenanceRetention != 0:
		return c.MaintenanceRetention.Duration()
	case c.MaintenanceHold != 0:
		return c.MaintenanceHold.Duration()
	case c.MaintenanceWindow != 0:
		return c.MaintenanceWindow.Duration()
	case c.MaintenanceRetentionSeconds > 0:
		return time.Duration(c.MaintenanceRetentionSeconds) * time.Second
	default:
		return 0
	}
}

func loadConfig(path string) (config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return config{}, err
	}
	var c config
	if err := json.Unmarshal(raw, &c); err != nil {
		return config{}, err
	}
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8088"
	}
	if c.StateDir == "" {
		return config{}, fmt.Errorf("state_dir required")
	}
	normalized := map[string]topology.Agent{}
	for name, a := range c.Inventory.Agents {
		normalized[strings.ToLower(strings.TrimSpace(name))] = a
	}
	c.Inventory.Agents = normalized
	return c, nil
}
func main() {
	configPath := flag.String("config", "wakeamp.json", "configuration file")
	flag.Parse()
	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	var clock expiry.Clock = expiry.RealClock{}
	if cfg.ManualTime != "" {
		at, err := time.Parse(time.RFC3339Nano, cfg.ManualTime)
		if err != nil {
			log.Fatal(err)
		}
		clock = expiry.NewManualClock(at)
	}
	svc, err := wakeamp.New(wakeamp.Options{
		Clock:                clock,
		Inventory:            cfg.Inventory,
		StateDir:             cfg.StateDir,
		MaintenanceRetention: cfg.maintenanceRetention(),
	})
	if err != nil {
		log.Fatal(err)
	}
	if d := cfg.maintenanceRetention(); d > 0 {
		log.Printf("planned-maintenance retention enabled: %s", d)
	}
	server := &http.Server{Addr: cfg.Listen, Handler: api.New(svc).Handler(), ReadHeaderTimeout: 5 * time.Second}
	log.Printf("wakeamp listening on %s", cfg.Listen)
	log.Fatal(server.ListenAndServe())
}
