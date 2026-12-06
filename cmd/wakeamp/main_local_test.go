package main

import (
	"testing"
	"time"
)

func TestMaintLocalConfigRetentionParsing(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want time.Duration
	}{
		{"go duration", `"5m"`, 5 * time.Minute},
		{"bare seconds string", `"300"`, 300 * time.Second},
		{"nanosecond number", `30000000000`, 30 * time.Second},
		{"null", `null`, 0},
		{"empty string", `""`, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var v retentionValue
			if err := v.UnmarshalJSON([]byte(tc.raw)); err != nil {
				t.Fatalf("UnmarshalJSON %s: %v", tc.raw, err)
			}
			if got := v.Duration(); got != tc.want {
				t.Fatalf("got %s want %s", got, tc.want)
			}
		})
	}
	if _, err := parseRetentionString("not-a-duration"); err == nil {
		t.Fatal("expected error for invalid retention")
	}
}

func TestMaintLocalExampleConfigEnablesRetention(t *testing.T) {
	cfg, err := loadConfig("../../examples/wakeamp.json")
	if err != nil {
		t.Fatalf("load example config: %v", err)
	}
	if got := cfg.maintenanceRetention(); got != 10*time.Minute {
		t.Fatalf("example maintenance_retention=%s want 10m", got)
	}
	if cfg.Listen != "127.0.0.1:8088" {
		t.Fatalf("listen=%q", cfg.Listen)
	}
}
