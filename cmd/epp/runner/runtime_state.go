/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	configapiv1 "github.com/llm-d/llm-d-router/apix/config/v1"
	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/handlers"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
	runserver "github.com/llm-d/llm-d-router/pkg/epp/server"
)

func hashConfigContent(data []byte) ([sha256.Size]byte, string) {
	sum := sha256.Sum256(data)
	return sum, hex.EncodeToString(sum[:])[:12]
}

// RuntimeSnapshot holds an immutable compiled EPP runtime generation. Each
// ext_proc stream pins a reference for its full request-to-response lifetime.
type RuntimeSnapshot struct {
	Generation      uint64
	FullHash        [sha256.Size]byte
	ContentHash     string
	LoadedAt        time.Time
	EffectiveConfig *configapiv1.EndpointPickerConfig
	FeatureGates    map[string]bool
	BootstrapSpec   bootstrapSpec
	FlowControlSpec string
	DataLayerSpec   string

	Handle            fwkplugin.Handle
	ManagedPlugins    map[string]*loader.ManagedPlugin
	Director          *requestcontrol.Director
	Scheduler         *scheduling.Scheduler
	SchedulerConfig   *scheduling.SchedulerConfig
	ParserRegistry    *handlers.ParserRegistry
	Responders        []fwkrh.Responder
	EvictionLookup    handlers.EvictChannelLookup
	Supporters        []appProtocolSupporter
	ReadinessCheckers []fwkplugin.ReadinessChecker

	refs       atomic.Int32
	retireOnce sync.Once
	onRetire   func()
}

func newRuntimeSnapshot() *RuntimeSnapshot {
	s := &RuntimeSnapshot{}
	s.refs.Store(1)
	return s
}

func (s *RuntimeSnapshot) tryAcquire() bool {
	for {
		cur := s.refs.Load()
		if cur <= 0 {
			return false
		}
		if s.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Release drops one reference on s, running onRetire once when refs reach 0.
func (s *RuntimeSnapshot) Release() {
	if s == nil {
		return
	}
	if s.refs.Add(-1) == 0 {
		s.retireOnce.Do(func() {
			if s.onRetire != nil {
				s.onRetire()
			}
		})
	}
}

// MarkRetired drops the active-state reference after a newer snapshot is published.
func (s *RuntimeSnapshot) MarkRetired() {
	s.Release()
}

// RuntimeState owns the atomic active RuntimeSnapshot pointer, tracks draining
// generations for metric pruning, and exposes operational state to HTTP/gRPC endpoints.
type RuntimeState struct {
	active                 atomic.Pointer[RuntimeSnapshot]
	metricsMgr             *loader.MetricsManager
	extraReadinessCheckers []fwkplugin.ReadinessChecker
	watchEnabled           bool

	statusMu         sync.RWMutex
	inSync           bool
	lastReloadResult string
	lastError        string
	lastErrorAt      time.Time
	liveGenerations  map[uint64]map[string]bool
}

func newRuntimeState(
	initial *RuntimeSnapshot,
	metricsMgr *loader.MetricsManager,
	watchEnabled bool,
	extraCheckers ...fwkplugin.ReadinessChecker,
) *RuntimeState {
	rs := &RuntimeState{
		metricsMgr:             metricsMgr,
		extraReadinessCheckers: slices.Clone(extraCheckers),
		watchEnabled:           watchEnabled,
		inSync:                 true,
		liveGenerations:        make(map[uint64]map[string]bool),
	}
	if initial != nil {
		rs.registerGeneration(initial)
		rs.active.Store(initial)
	}
	return rs
}

func (r *RuntimeState) registerGeneration(snap *RuntimeSnapshot) {
	pluginSet := make(map[string]bool, len(snap.ManagedPlugins))
	for name := range snap.ManagedPlugins {
		pluginSet[name] = true
	}
	r.statusMu.Lock()
	r.liveGenerations[snap.Generation] = pluginSet
	r.statusMu.Unlock()

	gen := snap.Generation
	managed := snap.ManagedPlugins
	prevRetire := snap.onRetire
	snap.onRetire = func() {
		if prevRetire != nil {
			prevRetire()
		}
		loader.ReleaseManagedPlugins(managed)

		r.statusMu.Lock()
		delete(r.liveGenerations, gen)
		union := make(map[string]bool)
		for _, names := range r.liveGenerations {
			for name := range names {
				union[name] = true
			}
		}
		r.statusMu.Unlock()

		r.metricsMgr.PruneUnreferenced(union)
	}
}

// Current returns the currently active RuntimeSnapshot without acquiring a stream reference.
func (r *RuntimeState) Current() *RuntimeSnapshot {
	if r == nil {
		return nil
	}
	return r.active.Load()
}

// Swap atomically publishes next as the active RuntimeSnapshot, marks operational
// sync status healthy, and initiates reference-counted retirement of the previous snapshot.
func (r *RuntimeState) Swap(next *RuntimeSnapshot) *RuntimeSnapshot {
	r.registerGeneration(next)
	r.statusMu.Lock()
	r.inSync = true
	r.lastReloadResult = metrics.ConfigReloadResultSuccess
	r.lastError = ""
	r.lastErrorAt = time.Time{}
	r.statusMu.Unlock()

	prev := r.active.Swap(next)
	if prev != nil {
		prev.MarkRetired()
	}
	return prev
}

// RecordFailure updates operational status after a failed reload or file read while
// keeping the active RuntimeSnapshot unchanged.
func (r *RuntimeState) RecordFailure(result string, err error, at time.Time) {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	r.inSync = false
	r.lastReloadResult = result
	if err != nil {
		r.lastError = err.Error()
	}
	r.lastErrorAt = at
}

// MarkInSync marks the active snapshot back in sync when a previously failing file
// reverts to the active configuration content. Returns true when transitioning from out-of-sync.
func (r *RuntimeState) MarkInSync() bool {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	wasOutOfSync := !r.inSync
	r.inSync = true
	r.lastError = ""
	r.lastErrorAt = time.Time{}
	return wasOutOfSync
}

// Close retires the active snapshot on process shutdown.
func (r *RuntimeState) Close() {
	if r == nil {
		return
	}
	if prev := r.active.Swap(nil); prev != nil {
		prev.MarkRetired()
	}
}

// AcquireStreamSnapshot implements handlers.SnapshotProvider.
func (r *RuntimeState) AcquireStreamSnapshot() *handlers.StreamSnapshot {
	if r == nil {
		return nil
	}
	for {
		snap := r.active.Load()
		if snap == nil {
			return nil
		}
		if snap.tryAcquire() {
			return handlers.NewStreamSnapshot(
				snap.Director,
				snap.ParserRegistry,
				snap.EvictionLookup,
				snap.Responders,
				snap.Release,
			)
		}
	}
}

func (r *RuntimeState) healthDependencies() ([]appProtocolSupporter, []fwkplugin.ReadinessChecker) {
	snap := r.Current()
	if snap == nil {
		return nil, r.extraReadinessCheckers
	}
	if len(r.extraReadinessCheckers) == 0 {
		return snap.Supporters, snap.ReadinessCheckers
	}
	checkers := make([]fwkplugin.ReadinessChecker, 0, len(snap.ReadinessCheckers)+len(r.extraReadinessCheckers))
	checkers = append(checkers, snap.ReadinessCheckers...)
	checkers = append(checkers, r.extraReadinessCheckers...)
	return snap.Supporters, checkers
}

// ConfigDebugSnapshot implements runserver.ConfigStateProvider.
func (r *RuntimeState) ConfigDebugSnapshot() runserver.ConfigDebugSnapshot {
	snap := r.Current()
	r.statusMu.RLock()
	inSync := r.inSync
	lastResult := r.lastReloadResult
	lastErr := r.lastError
	lastErrAt := r.lastErrorAt
	r.statusMu.RUnlock()

	out := runserver.ConfigDebugSnapshot{
		InSync:           inSync,
		WatchEnabled:     r.watchEnabled,
		LastReloadResult: lastResult,
		LastError:        lastErr,
	}
	if !lastErrAt.IsZero() {
		out.LastErrorAt = lastErrAt.UTC().Format(time.RFC3339Nano)
	}
	if snap == nil {
		return out
	}

	out.Generation = snap.Generation
	out.ContentHash = snap.ContentHash
	out.LoadedAt = snap.LoadedAt.UTC().Format(time.RFC3339Nano)
	out.EffectiveConfig = snap.EffectiveConfig

	pluginNames := slices.Sorted(maps.Keys(snap.ManagedPlugins))
	out.Plugins = make([]runserver.PluginDebugSummary, 0, len(pluginNames))
	for _, name := range pluginNames {
		mp := snap.ManagedPlugins[name]
		out.Plugins = append(out.Plugins, runserver.PluginDebugSummary{
			Name:            mp.Name,
			Type:            mp.Type,
			Origin:          string(mp.Origin),
			SinceGeneration: mp.SinceGeneration,
		})
	}
	return out
}

// DynamicHandle returns a fwkplugin.Handle whose Context() is servingCtx and whose
// plugin lookups read atomically from the active RuntimeSnapshot.
func (r *RuntimeState) DynamicHandle(servingCtx context.Context) fwkplugin.Handle {
	return &dynamicHandle{
		servingCtx: servingCtx,
		state:      r,
	}
}

type dynamicHandle struct {
	servingCtx context.Context
	state      *RuntimeState
}

func (d *dynamicHandle) activeHandle() fwkplugin.Handle {
	if snap := d.state.Current(); snap != nil {
		return snap.Handle
	}
	return nil
}

func (d *dynamicHandle) Context() context.Context {
	return d.servingCtx
}

func (d *dynamicHandle) Plugin(name string) fwkplugin.Plugin {
	if h := d.activeHandle(); h != nil {
		return h.Plugin(name)
	}
	return nil
}

func (d *dynamicHandle) AddPlugin(name string, plugin fwkplugin.Plugin) {
	if h := d.activeHandle(); h != nil {
		h.AddPlugin(name, plugin)
	}
}

func (d *dynamicHandle) GetAllPlugins() []fwkplugin.Plugin {
	if h := d.activeHandle(); h != nil {
		return h.GetAllPlugins()
	}
	return nil
}

func (d *dynamicHandle) GetAllPluginsWithNames() map[string]fwkplugin.Plugin {
	if h := d.activeHandle(); h != nil {
		return h.GetAllPluginsWithNames()
	}
	return map[string]fwkplugin.Plugin{}
}

func (d *dynamicHandle) PodList() []types.NamespacedName {
	if h := d.activeHandle(); h != nil {
		return h.PodList()
	}
	return nil
}

func (d *dynamicHandle) Metrics() fwkplugin.MetricsRecorder {
	if h := d.activeHandle(); h != nil {
		return h.Metrics()
	}
	return nil
}

func (d *dynamicHandle) CrossReplicaSyncer() fwkplugin.Plugin {
	if h := d.activeHandle(); h != nil {
		return h.CrossReplicaSyncer()
	}
	return nil
}

func (d *dynamicHandle) SetCrossReplicaSyncer(syncer fwkplugin.Plugin) {
	if h := d.activeHandle(); h != nil {
		h.SetCrossReplicaSyncer(syncer)
	}
}

func (d *dynamicHandle) RefreshMetricsInterval() time.Duration {
	if h := d.activeHandle(); h != nil {
		return h.RefreshMetricsInterval()
	}
	return 0
}

func (d *dynamicHandle) SchedulingProfileNames() sets.Set[string] {
	if h := d.activeHandle(); h != nil {
		return h.SchedulingProfileNames()
	}
	return nil
}
