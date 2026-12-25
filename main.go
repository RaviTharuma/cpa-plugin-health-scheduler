package main

/*
#include <stdint.h>

extern int32_t cliproxy_plugin_init_v2(void*, void*);
*/
import "C"

import (
	"fmt"
	"sort"
	"sync"
	"unsafe"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	wire "github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi/v2"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi/v2/native"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

var pluginVersion = "0.1.0"

func main() {}

type abiLifecycleRequest struct {
	ConfigYAML []byte `json:"config_yaml"`
	PluginDir  string `json:"plugin_dir,omitempty"`
}

type abiRegistration struct {
	SchemaVersion uint32             `json:"schema_version"`
	Metadata      pluginapi.Metadata `json:"metadata"`
	Capabilities  abiCapabilities    `json:"capabilities"`
}

type abiCapabilities struct {
	Scheduler                 bool `json:"scheduler"`
	SchedulerAcrossPriorities bool `json:"scheduler_across_priorities,omitempty"`
	UsagePlugin               bool `json:"usage_plugin"`
	ManagementAPI             bool `json:"management_api"`
}

type usageEvent struct {
	AuthID  string  `json:"auth_id"`
	Failed  bool    `json:"failed"`
	TTFBMS  float64 `json:"ttfb_ms"`
}

type v2Instance struct {
	mu           sync.RWMutex
	sched        *healthScheduler
	shuttingDown bool
	inFlight     sync.WaitGroup
}

//export cliproxy_plugin_init_v2
func cliproxy_plugin_init_v2(host, plugin unsafe.Pointer) C.int32_t {
	inst := &v2Instance{}
	return C.int32_t(native.Init(host, plugin, inst.handleCall, inst.shutdown))
}

func (inst *v2Instance) shutdown() {
	inst.mu.Lock()
	inst.shuttingDown = true
	inst.sched = nil
	inst.mu.Unlock()
	inst.inFlight.Wait()
}

func (inst *v2Instance) beginCall() (*healthScheduler, func(), error) {
	inst.mu.RLock()
	defer inst.mu.RUnlock()
	if inst.shuttingDown {
		return nil, nil, fmt.Errorf("%s plugin is shutting down", pluginName)
	}
	if inst.sched == nil {
		return nil, nil, fmt.Errorf("%s plugin is not registered", pluginName)
	}
	inst.inFlight.Add(1)
	return inst.sched, inst.inFlight.Done, nil
}

func (inst *v2Instance) pick(req pluginapi.SchedulerPickRequest) pluginapi.SchedulerPickResponse {
	s, _, err := inst.beginCall()
	if err != nil || !s.cfg.Enabled || len(req.Candidates) == 0 {
		return pluginapi.SchedulerPickResponse{}
	}
	stats := s.snapshot(false)
	var medians []float64
	for _, c := range req.Candidates {
		if st, ok := stats[c.ID]; ok && st.ttfbSamples > 0 {
			medians = append(medians, st.meanTTFB)
		}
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

	bestID := req.Candidates[0].ID
	bestScore := -1e18
	for _, c := range req.Candidates {
		base := float64(c.Priority)
		st := stats[c.ID]
		score := effectivePriority(base, st, medianTTFB, len(medians) >= 2, s.cfg)
		if score > bestScore {
			bestScore = score
			bestID = c.ID
		}
	}
	return pluginapi.SchedulerPickResponse{Handled: true, AuthID: bestID}
}

func (inst *v2Instance) handleCall(call *wire.Call) (*wire.Result, error) {
	switch call.Method() {
	case pluginabi.MethodPluginRegister, pluginabi.MethodPluginReconfigure:
		var req abiLifecycleRequest
		if errDecode := call.Borrow(&req); errDecode != nil {
			return nil, errDecode
		}
		cfg, errCfg := parseConfig(req.ConfigYAML)
		if errCfg != nil {
			return nil, errCfg
		}
		inst.mu.Lock()
		if inst.shuttingDown {
			inst.mu.Unlock()
			return nil, fmt.Errorf("%s plugin is shutting down", pluginName)
		}
		inst.sched = newHealthScheduler(cfg)
		inst.mu.Unlock()
		return &wire.Result{Data: abiRegistration{
			SchemaVersion: pluginabi.SchemaVersion,
			Metadata: pluginapi.Metadata{
				Name:             pluginName,
				Version:          pluginVersion,
				Author:           "RaviTharuma",
				GitHubRepository: "https://github.com/RaviTharuma/cpa-plugin-health-scheduler",
			},
			Capabilities: abiCapabilities{
				Scheduler:                 true,
				SchedulerAcrossPriorities: true,
				UsagePlugin:               true,
				ManagementAPI:             true,
			},
		}}, nil
	case pluginabi.MethodPluginQuiesce:
		return nil, nil
	case pluginabi.MethodSchedulerPick:
		s, done, errBegin := inst.beginCall()
		if errBegin != nil {
			return nil, errBegin
		}
		defer done()
		var req pluginapi.SchedulerPickRequest
		if errDecode := call.Borrow(&req); errDecode != nil {
			return nil, errDecode
		}
		_ = s
		return &wire.Result{Data: inst.pick(req)}, nil
	case pluginabi.MethodUsageHandle:
		s, done, errBegin := inst.beginCall()
		if errBegin != nil {
			return nil, errBegin
		}
		defer done()
		var ev usageEvent
		if errDecode := call.Borrow(&ev); errDecode == nil && ev.AuthID != "" {
			s.record(ev.AuthID, ev.Failed, ev.TTFBMS, ev.TTFBMS > 0)
		}
		return &wire.Result{}, nil
	case pluginabi.MethodManagementRegister:
		return &wire.Result{Data: map[string]any{
			"routes": []map[string]string{
				{"method": "GET", "path": "/health-scheduler/stats"},
			},
		}}, nil
	case pluginabi.MethodManagementHandle:
		s, done, errBegin := inst.beginCall()
		if errBegin != nil {
			return nil, errBegin
		}
		defer done()
		snap := s.snapshot(true)
		body, _ := json.Marshal(snap)
		return &wire.Result{Data: map[string]any{
			"status_code": 200,
			"headers":     map[string][]string{"Content-Type": {"application/json"}},
			"body":        body,
		}}, nil
	default:
		return nil, pluginabi.NewError("unknown_method", "unknown method: "+call.Method())
	}
}
