package main

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	pluginName          = "health-scheduler"
	defaultWindow       = 30 * time.Minute
	defaultWFail        = 100.0
	defaultNMinHealth   = 20.0
	defaultWTTFB        = 20.0
	defaultSMax         = 2.0
	defaultNMinTTFB     = 10.0
	defaultRefreshEvery = 30 * time.Second
)

type pluginConfig struct {
	Enabled      bool    `yaml:"enabled"`
	Window       string  `yaml:"window"`
	RefreshEvery string  `yaml:"refresh_every"`
	WFail        float64 `yaml:"w_fail"`
	NMinHealth   float64 `yaml:"n_min_health"`
	WTTFB        float64 `yaml:"w_ttfb"`
	SMax         float64 `yaml:"s_max"`
	NMinTTFB     float64 `yaml:"n_min_ttfb"`

	windowDur  time.Duration
	refreshDur time.Duration
}

func parseConfig(raw []byte) (pluginConfig, error) {
	cfg := pluginConfig{
		Enabled:      true,
		Window:       defaultWindow.String(),
		RefreshEvery: defaultRefreshEvery.String(),
		WFail:        defaultWFail,
		NMinHealth:   defaultNMinHealth,
		WTTFB:        defaultWTTFB,
		SMax:         defaultSMax,
		NMinTTFB:     defaultNMinTTFB,
	}
	if len(strings.TrimSpace(string(raw))) > 0 {
		if errUnmarshal := yaml.Unmarshal(raw, &cfg); errUnmarshal != nil {
			return pluginConfig{}, fmt.Errorf("parse health-scheduler config: %w", errUnmarshal)
		}
	}
	if d, err := time.ParseDuration(cfg.Window); err == nil && d > 0 {
		cfg.windowDur = d
	} else {
		cfg.windowDur = defaultWindow
	}
	if d, err := time.ParseDuration(cfg.RefreshEvery); err == nil && d > 0 {
		cfg.refreshDur = d
	} else {
		cfg.refreshDur = defaultRefreshEvery
	}
	return cfg, nil
}

type sample struct {
	ts     time.Time
	failed bool
	ttfbMS float64
	hasTTFB bool
}

type channelStats struct {
	authID      string
	requests    int
	failures    int
	ttfbSamples int
	meanTTFB    float64
	failRate    float64
	score       float64
}

type healthScheduler struct {
	cfg     pluginConfig
	nowFunc func() time.Time

	mu       sync.RWMutex
	samples  map[string][]sample
	cachedAt time.Time
	cached   map[string]channelStats
}

func newHealthScheduler(cfg pluginConfig) *healthScheduler {
	return &healthScheduler{
		cfg:     cfg,
		nowFunc: time.Now,
		samples: make(map[string][]sample),
		cached:  make(map[string]channelStats),
	}
}

func (h *healthScheduler) record(authID string, failed bool, ttfbMS float64, hasTTFB bool) {
	if authID == "" {
		return
	}
	now := h.nowFunc()
	cutoff := now.Add(-h.cfg.windowDur)
	h.mu.Lock()
	defer h.mu.Unlock()
	list := append(h.samples[authID], sample{ts: now, failed: failed, ttfbMS: ttfbMS, hasTTFB: hasTTFB})
	trim := 0
	for trim < len(list) && list[trim].ts.Before(cutoff) {
		trim++
	}
	if trim > 0 {
		list = append([]sample(nil), list[trim:]...)
	}
	h.samples[authID] = list
}

// snapshot returns per-channel stats refreshed at most once per RefreshEvery interval.
func (h *healthScheduler) snapshot(force bool) map[string]channelStats {
	now := h.nowFunc()
	h.mu.RLock()
	if !force && !h.cachedAt.IsZero() && now.Sub(h.cachedAt) < h.cfg.refreshDur {
		out := make(map[string]channelStats, len(h.cached))
		for k, v := range h.cached {
			out[k] = v
		}
		h.mu.RUnlock()
		return out
	}
	h.mu.RUnlock()

	h.mu.Lock()
	defer h.mu.Unlock()
	cutoff := now.Add(-h.cfg.windowDur)
	computed := make(map[string]channelStats, len(h.samples))
	var medians []float64
	for id, list := range h.samples {
		var reqs, fails, tCount int
		var tSum float64
		for _, s := range list {
			if s.ts.Before(cutoff) {
				continue
			}
			reqs++
			if s.failed {
				fails++
			}
			if s.hasTTFB && s.ttfbMS > 0 {
				tCount++
				tSum += s.ttfbMS
			}
		}
		if reqs == 0 {
			continue
		}
		cs := channelStats{
			authID:      id,
			requests:    reqs,
			failures:    fails,
			ttfbSamples: tCount,
			failRate:    float64(fails) / float64(reqs),
		}
		if tCount > 0 {
			cs.meanTTFB = tSum / float64(tCount)
			medians = append(medians, cs.meanTTFB)
		}
		computed[id] = cs
	}

	var medianTTFB float64
	if len(medians) >= 2 {
		sort.Float64s(medians)
		mid := len(medians) / 2
		if len(medians)%2 == 0 {
			medianTTFB = (medians[mid-1] + medians[mid]) / 2.0
		} else {
			medianTTFB = medians[mid]
		}
	}

	for id, cs := range computed {
		cs.score = effectivePriority(0, cs, medianTTFB, len(medians) >= 2, h.cfg)
		computed[id] = cs
	}

	h.cached = computed
	h.cachedAt = now
	out := make(map[string]channelStats, len(computed))
	for k, v := range computed {
		out[k] = v
	}
	return out
}

// effectivePriority implements:
// failure_confidence = min(1.0, n_req / N_min_health)
// failure_penalty    = fail_rate * W_fail * failure_confidence
// relative_slowness  = clamp((mean_ttfb / median_ttfb) - 1, 0, S_max)
// ttfb_confidence    = min(1.0, n_ttfb / N_min_ttfb)
// effective_priority = base - failure_penalty - (relative_slowness * W_ttfb * ttfb_confidence)
func effectivePriority(base float64, cs channelStats, medianTTFB float64, applyTTFB bool, cfg pluginConfig) float64 {
	failConf := 1.0
	if cfg.NMinHealth > 0 {
		failConf = math.Min(1.0, float64(cs.requests)/cfg.NMinHealth)
	}
	failPenalty := cs.failRate * cfg.WFail * failConf

	ttfbPenalty := 0.0
	if applyTTFB && medianTTFB > 0 && cs.ttfbSamples > 0 {
		relSlow := (cs.meanTTFB / medianTTFB) - 1.0
		if relSlow < 0 {
			relSlow = 0
		}
		if relSlow > cfg.SMax {
			relSlow = cfg.SMax
		}
		ttfbConf := 1.0
		if cfg.NMinTTFB > 0 {
			ttfbConf = math.Min(1.0, float64(cs.ttfbSamples)/cfg.NMinTTFB)
		}
		ttfbPenalty = relSlow * cfg.WTTFB * ttfbConf
	}
	return base - failPenalty - ttfbPenalty
}
