package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
	"wakeamp"
	"wakeamp/api"
	"wakeamp/expiry"
	"wakeamp/topology"
)

type config struct {
	Listen     string             `json:"listen"`
	StateDir   string             `json:"state_dir"`
	ManualTime string             `json:"manual_time,omitempty"`
	Inventory  topology.Inventory `json:"inventory"`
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
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: cfg.Inventory, StateDir: cfg.StateDir})
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: cfg.Listen, Handler: api.New(svc).Handler(), ReadHeaderTimeout: 5 * time.Second}
	log.Printf("wakeamp listening on %s", cfg.Listen)
	log.Fatal(server.ListenAndServe())
}
