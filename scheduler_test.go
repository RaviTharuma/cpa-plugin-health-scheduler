package main

import (
	"math"
	"testing"
	"time"
)

func TestEffectivePriorityFormula(t *testing.T) {
	cfg, err := parseConfig(nil)
	if err != nil {
		t.Fatalf("parseConfig failed: %v", err)
	}

	// Below N_min_health (10 / 20 = 0.5 confidence), 50% fail rate => penalty = 0.5 * 100 * 0.5 = 25
	cs := channelStats{authID: "a", requests: 10, failures: 5, failRate: 0.5}
	got := effectivePriority(100, cs, 0, false, cfg)
	if math.Abs(got-75.0) > 1e-6 {
		t.Fatalf("got score=%v, want 75.0", got)
	}

	// TTFB penalty capped at S_max = 2.0 (3x median), full confidence (10/10) => penalty = 2 * 20 * 1 = 40
	csSlow := channelStats{authID: "b", requests: 20, failures: 0, failRate: 0, ttfbSamples: 10, meanTTFB: 500}
	gotSlow := effectivePriority(100, csSlow, 100, true, cfg)
	if math.Abs(gotSlow-60.0) > 1e-6 {
		t.Fatalf("got capped slow score=%v, want 60.0", gotSlow)
	}

	// Single channel (<2 with TTFB samples) receives zero TTFB penalty.
	gotSingle := effectivePriority(100, csSlow, 100, false, cfg)
	if math.Abs(gotSingle-100.0) > 1e-6 {
		t.Fatalf("got single-channel score=%v, want 100.0", gotSingle)
	}
}

func TestWindowExpiry(t *testing.T) {
	cfg, _ := parseConfig([]byte(`window: 30m
refresh_every: 30s`))
	s := newHealthScheduler(cfg)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	s.nowFunc = func() time.Time { return now }

	s.record("c1", true, 200, true)
	snap := s.snapshot(true)
	if snap["c1"].requests != 1 || snap["c1"].failures != 1 {
		t.Fatalf("unexpected snap: %+v", snap)
	}
	now = now.Add(31 * time.Minute)
	snap = s.snapshot(true)
	if _, ok := snap["c1"]; ok {
		t.Fatalf("expected expired channel to drop out of window: %+v", snap)
	}
}
