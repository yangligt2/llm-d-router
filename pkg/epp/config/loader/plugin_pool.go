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

package loader

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

// PluginOrigin classifies how a plugin instance entered a configuration generation.
type PluginOrigin string

const (
	PluginOriginStartup  PluginOrigin = "startup"
	PluginOriginReused   PluginOrigin = "reused"
	PluginOriginReloaded PluginOrigin = "reloaded"
	PluginOriginAdded    PluginOrigin = "added"
)

// PluginStateCore owns the cancellable context and optional io.Closer of a
// plugin state lifecycle across one or more reference-counted generations.
type PluginStateCore struct {
	refs          atomic.Int32
	ctx           context.Context
	cancel        context.CancelFunc
	closer        io.Closer
	closeOnce     sync.Once
	runtimeHandle atomic.Pointer[fwkplugin.Handle]
}

// Context returns the lifecycle context shared by all generations retaining c.
func (c *PluginStateCore) Context() context.Context {
	if c == nil {
		return nil
	}
	return c.ctx
}

// SetRuntimeHandle updates the active generation handle consulted by background
// goroutines invoking PodList or CrossReplicaSyncer on a shared core.
func (c *PluginStateCore) SetRuntimeHandle(h fwkplugin.Handle) {
	if c == nil || h == nil {
		return
	}
	c.runtimeHandle.Store(&h)
}

func (c *PluginStateCore) activeRuntimeHandle() fwkplugin.Handle {
	if c == nil {
		return nil
	}
	ptr := c.runtimeHandle.Load()
	if ptr == nil {
		return nil
	}
	return *ptr
}

// Retain increments the generation reference count on c.
func (c *PluginStateCore) Retain() {
	if c == nil {
		return
	}
	c.refs.Add(1)
}

// Release decrements the generation reference count on c, cancelling its
// context and closing its resource when the final generation drains.
func (c *PluginStateCore) Release() {
	if c == nil {
		return
	}
	if c.refs.Add(-1) == 0 {
		c.closeOnce.Do(func() {
			if c.cancel != nil {
				c.cancel()
			}
			if c.closer != nil {
				_ = c.closer.Close()
			}
		})
	}
}

// ManagedPlugin tracks a resolved plugin instance and the inputs observed by
// its factory so unchanged plugins can be reused across reloads.
type ManagedPlugin struct {
	Name            string
	Type            string
	CanonicalParams []byte
	Plugin          fwkplugin.Plugin
	Origin          PluginOrigin
	SinceGeneration uint64
	Core            *PluginStateCore

	lookedUpPlugins     map[string]fwkplugin.Plugin
	readAllPlugins      bool
	priorPluginsSummary string
	readProfileNames    bool
	profileNames        sets.Set[string]
}

// StageDiff summarizes plugin transitions in a candidate generation.
type StageDiff struct {
	Reused   []string
	Reloaded []string
	Added    []string
	Removed  []string
}

// StagePool resolves plugins for a single candidate generation against the
// active generation's ManagedPlugin map.
type StagePool struct {
	servingCtx     context.Context
	generation     uint64
	prev           map[string]*ManagedPlugin
	metricsSession *StageSession

	mu          sync.Mutex
	resolved    map[string]*ManagedPlugin
	retained    []*PluginStateCore
	created     []*PluginStateCore
	commitHooks []fwkplugin.CommitFunc
	baseHandles map[*PluginStateCore]fwkplugin.Handle
	done        bool
}

// NewStagePool creates a StagePool for building generation from prev.
func NewStagePool(
	servingCtx context.Context,
	generation uint64,
	prev map[string]*ManagedPlugin,
	metricsSession *StageSession,
) *StagePool {
	return &StagePool{
		servingCtx:     servingCtx,
		generation:     generation,
		prev:           prev,
		metricsSession: metricsSession,
		resolved:       make(map[string]*ManagedPlugin),
		baseHandles:    make(map[*PluginStateCore]fwkplugin.Handle),
	}
}

// Lookup returns the ManagedPlugin staged under name, or nil if absent.
func (p *StagePool) Lookup(name string) *ManagedPlugin {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.resolved[name]
}

// Resolve instantiates, reloads, or reuses the named plugin for the candidate generation.
func (p *StagePool) Resolve(name, pluginType string, rawParams json.RawMessage, baseHandle fwkplugin.Handle) (fwkplugin.Plugin, error) {
	canonParams := CanonicalizeJSON(rawParams)
	prevEntry := p.prev[name]

	if p.canReuse(prevEntry, pluginType, canonParams, baseHandle) {
		prevEntry.Core.Retain()
		p.metricsSession.MarkPluginRetained(name)
		reused := *prevEntry
		reused.Origin = PluginOriginReused
		p.mu.Lock()
		p.retained = append(p.retained, prevEntry.Core)
		if baseHandle != nil && prevEntry.Core != nil {
			p.baseHandles[prevEntry.Core] = baseHandle
		}
		p.resolved[name] = &reused
		p.mu.Unlock()
		return reused.Plugin, nil
	}

	if prevEntry != nil && prevEntry.Type == pluginType {
		if reloadable, ok := prevEntry.Plugin.(fwkplugin.Reloadable); ok {
			coreCtx := prevEntry.Core.Context()
			if coreCtx == nil {
				coreCtx = p.servingCtx
			}
			priorSummary := summarizeHandlePlugins(baseHandle)
			th := newTrackedHandle(coreCtx, baseHandle, p.metricsSession.Scope(name), prevEntry.Core)
			var decoder *json.Decoder
			if len(rawParams) > 0 {
				decoder = fwkplugin.StrictDecoder(rawParams)
			}
			reloadedInst, commitFn, err := reloadable.Reload(decoder, th)
			if err == nil {
				prevEntry.Core.Retain()
				p.metricsSession.MarkPluginRetained(name)
				lookedUp, readAll, readProfiles, capturedProfiles := th.snapshot()
				entry := &ManagedPlugin{
					Name:                name,
					Type:                pluginType,
					CanonicalParams:     canonParams,
					Plugin:              reloadedInst,
					Origin:              PluginOriginReloaded,
					SinceGeneration:     prevEntry.SinceGeneration,
					Core:                prevEntry.Core,
					lookedUpPlugins:     lookedUp,
					readAllPlugins:      readAll,
					priorPluginsSummary: priorSummary,
					readProfileNames:    readProfiles,
					profileNames:        capturedProfiles,
				}
				p.mu.Lock()
				p.retained = append(p.retained, prevEntry.Core)
				if commitFn != nil {
					p.commitHooks = append(p.commitHooks, commitFn)
				}
				if baseHandle != nil && prevEntry.Core != nil {
					p.baseHandles[prevEntry.Core] = baseHandle
				}
				p.resolved[name] = entry
				p.mu.Unlock()
				return reloadedInst, nil
			}
			if !errors.Is(err, fwkplugin.ErrReloadFallbackToFactory) {
				return nil, err
			}
		}
	}

	factory, ok := fwkplugin.Registry[pluginType]
	if !ok {
		return nil, fmt.Errorf("plugin type '%s' not found in registry", pluginType)
	}

	parentCtx := p.servingCtx
	if parentCtx == nil && baseHandle != nil {
		parentCtx = baseHandle.Context()
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	pluginCtx, cancel := context.WithCancel(parentCtx)
	priorSummary := summarizeHandlePlugins(baseHandle)
	core := &PluginStateCore{
		ctx:    pluginCtx,
		cancel: cancel,
	}
	if baseHandle != nil {
		core.runtimeHandle.Store(&baseHandle)
	}
	core.refs.Store(1)
	th := newTrackedHandle(pluginCtx, baseHandle, p.metricsSession.Scope(name), core)

	var decoder *json.Decoder
	if len(rawParams) > 0 {
		decoder = fwkplugin.StrictDecoder(rawParams)
	}
	inst, err := factory(name, decoder, th)
	if err != nil {
		cancel()
		return nil, err
	}
	if closer, ok := inst.(io.Closer); ok {
		core.closer = closer
	}

	origin := PluginOriginAdded
	if p.generation == 1 {
		origin = PluginOriginStartup
	} else if prevEntry != nil && prevEntry.Type == pluginType {
		origin = PluginOriginReloaded
	}

	lookedUp, readAll, readProfiles, capturedProfiles := th.snapshot()
	entry := &ManagedPlugin{
		Name:                name,
		Type:                pluginType,
		CanonicalParams:     canonParams,
		Plugin:              inst,
		Origin:              origin,
		SinceGeneration:     p.generation,
		Core:                core,
		lookedUpPlugins:     lookedUp,
		readAllPlugins:      readAll,
		priorPluginsSummary: priorSummary,
		readProfileNames:    readProfiles,
		profileNames:        capturedProfiles,
	}

	p.mu.Lock()
	p.created = append(p.created, core)
	if baseHandle != nil {
		p.baseHandles[core] = baseHandle
	}
	p.resolved[name] = entry
	p.mu.Unlock()
	return inst, nil
}

// AutoProducerFactoryRegistry returns a FactoryFunc map wrapping fwkplugin.Registry
// so CreateMissingDataProducers resolves default producers through StagePool.
func (p *StagePool) AutoProducerFactoryRegistry() map[string]fwkplugin.FactoryFunc {
	wrapped := make(map[string]fwkplugin.FactoryFunc, len(fwkplugin.Registry))
	for pluginType := range fwkplugin.Registry {
		pt := pluginType
		wrapped[pt] = func(name string, _ *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
			return p.Resolve(name, pt, nil, handle)
		}
	}
	return wrapped
}

// NewlyCreatedPlugins returns plugins freshly constructed during this Stage
// (excluding unchanged reused instances).
func (p *StagePool) NewlyCreatedPlugins() []fwkplugin.Plugin {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]fwkplugin.Plugin, 0, len(p.created))
	for _, entry := range p.resolved {
		if entry.Origin != PluginOriginReused {
			out = append(out, entry.Plugin)
		}
	}
	return out
}

// Commit finalizes the StagePool, runs CommitFuncs for reloaded plugins, and
// returns the committed ManagedPlugin map and transition summary.
func (p *StagePool) Commit() (map[string]*ManagedPlugin, StageDiff) {
	p.mu.Lock()
	p.done = true
	hooks := slices.Clone(p.commitHooks)
	p.commitHooks = nil
	baseHandles := maps.Clone(p.baseHandles)
	p.baseHandles = nil
	committed := maps.Clone(p.resolved)
	p.mu.Unlock()

	for core, bh := range baseHandles {
		core.SetRuntimeHandle(bh)
	}
	for _, fn := range hooks {
		fn()
	}
	p.metricsSession.Commit()

	var diff StageDiff
	for _, name := range slices.Sorted(maps.Keys(committed)) {
		switch committed[name].Origin {
		case PluginOriginReused:
			diff.Reused = append(diff.Reused, name)
		case PluginOriginReloaded:
			diff.Reloaded = append(diff.Reloaded, name)
		case PluginOriginAdded, PluginOriginStartup:
			diff.Added = append(diff.Added, name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(p.prev)) {
		if _, exists := committed[name]; !exists {
			diff.Removed = append(diff.Removed, name)
		}
	}
	return committed, diff
}

// Abort rolls back all retained core references, cancels newly created plugin
// contexts, and aborts staged metric collectors without running CommitFuncs.
func (p *StagePool) Abort() {
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	retained := p.retained
	created := p.created
	p.retained = nil
	p.created = nil
	p.commitHooks = nil
	p.baseHandles = nil
	p.mu.Unlock()

	p.metricsSession.Abort()
	for _, core := range retained {
		core.Release()
	}
	for _, core := range created {
		core.Release()
	}
}

// ReleaseManagedPlugins decrements the generation reference on every plugin core in entries.
func ReleaseManagedPlugins(entries map[string]*ManagedPlugin) {
	for _, entry := range entries {
		if entry != nil && entry.Core != nil {
			entry.Core.Release()
		}
	}
}

func (p *StagePool) canReuse(prev *ManagedPlugin, pluginType string, canonParams []byte, baseHandle fwkplugin.Handle) bool {
	if prev == nil || prev.Type != pluginType {
		return false
	}
	if !bytes.Equal(prev.CanonicalParams, canonParams) {
		return false
	}
	if baseHandle != nil {
		for depName, prevDep := range prev.lookedUpPlugins {
			if baseHandle.Plugin(depName) != prevDep {
				return false
			}
		}
		if prev.readAllPlugins && summarizeHandlePlugins(baseHandle) != prev.priorPluginsSummary {
			return false
		}
		if prev.readProfileNames && !baseHandle.SchedulingProfileNames().Equal(prev.profileNames) {
			return false
		}
	}
	return true
}

func summarizeHandlePlugins(h fwkplugin.Handle) string {
	if h == nil {
		return ""
	}
	all := h.GetAllPluginsWithNames()
	if len(all) == 0 {
		return ""
	}
	parts := make([]string, 0, len(all))
	for name, plg := range all {
		if plg == nil {
			continue
		}
		parts = append(parts, name+":"+plg.TypedName().Type)
	}
	slices.Sort(parts)
	return strings.Join(parts, ",")
}

// CanonicalizeJSON normalizes raw JSON parameter bytes so semantically identical
// JSON objects with different key ordering or whitespace compare equal.
func CanonicalizeJSON(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return bytes.Clone(trimmed)
	}
	var trailing any
	if dec.Decode(&trailing) != io.EOF {
		return bytes.Clone(trimmed)
	}
	out, err := json.Marshal(val)
	if err != nil {
		return bytes.Clone(trimmed)
	}
	return out
}

type trackedHandle struct {
	base            fwkplugin.Handle
	ctx             context.Context
	metricsRecorder fwkplugin.MetricsRecorder
	core            *PluginStateCore

	mu               sync.Mutex
	sealTracking     bool
	lookedUp         map[string]fwkplugin.Plugin
	readAllPlugins   bool
	readProfileNames bool
	capturedProfiles sets.Set[string]
}

func newTrackedHandle(ctx context.Context, base fwkplugin.Handle, recorder fwkplugin.MetricsRecorder, core *PluginStateCore) *trackedHandle {
	if recorder == nil && base != nil {
		recorder = base.Metrics()
	}
	return &trackedHandle{
		base:            base,
		ctx:             ctx,
		metricsRecorder: recorder,
		core:            core,
		lookedUp:        make(map[string]fwkplugin.Plugin),
	}
}

func (t *trackedHandle) snapshot() (map[string]fwkplugin.Plugin, bool, bool, sets.Set[string]) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sealTracking = true
	return maps.Clone(t.lookedUp), t.readAllPlugins, t.readProfileNames, t.capturedProfiles.Clone()
}

func (t *trackedHandle) Context() context.Context {
	return t.ctx
}

func (t *trackedHandle) Plugin(name string) fwkplugin.Plugin {
	if t.base == nil {
		return nil
	}
	plg := t.base.Plugin(name)
	t.mu.Lock()
	if !t.sealTracking {
		t.lookedUp[name] = plg
	}
	t.mu.Unlock()
	return plg
}

func (t *trackedHandle) AddPlugin(name string, plugin fwkplugin.Plugin) {
	if t.base != nil {
		t.base.AddPlugin(name, plugin)
	}
}

func (t *trackedHandle) GetAllPlugins() []fwkplugin.Plugin {
	t.mu.Lock()
	if !t.sealTracking {
		t.readAllPlugins = true
	}
	t.mu.Unlock()
	if t.base == nil {
		return nil
	}
	return t.base.GetAllPlugins()
}

func (t *trackedHandle) GetAllPluginsWithNames() map[string]fwkplugin.Plugin {
	t.mu.Lock()
	if !t.sealTracking {
		t.readAllPlugins = true
	}
	t.mu.Unlock()
	if t.base == nil {
		return nil
	}
	return t.base.GetAllPluginsWithNames()
}

func (t *trackedHandle) PodList() []types.NamespacedName {
	if rh := t.core.activeRuntimeHandle(); rh != nil {
		return rh.PodList()
	}
	if t.base == nil {
		return nil
	}
	return t.base.PodList()
}

func (t *trackedHandle) Metrics() fwkplugin.MetricsRecorder {
	return t.metricsRecorder
}

func (t *trackedHandle) CrossReplicaSyncer() fwkplugin.Plugin {
	if rh := t.core.activeRuntimeHandle(); rh != nil {
		return rh.CrossReplicaSyncer()
	}
	if t.base == nil {
		return nil
	}
	return t.base.CrossReplicaSyncer()
}

func (t *trackedHandle) SetCrossReplicaSyncer(syncer fwkplugin.Plugin) {
	if t.base != nil {
		t.base.SetCrossReplicaSyncer(syncer)
	}
}

func (t *trackedHandle) RefreshMetricsInterval() time.Duration {
	if t.base == nil {
		return 0
	}
	return t.base.RefreshMetricsInterval()
}

func (t *trackedHandle) SchedulingProfileNames() sets.Set[string] {
	if t.base == nil {
		t.mu.Lock()
		if !t.sealTracking {
			t.readProfileNames = true
		}
		t.mu.Unlock()
		return nil
	}
	names := t.base.SchedulingProfileNames()
	t.mu.Lock()
	if !t.sealTracking {
		t.readProfileNames = true
		t.capturedProfiles = names.Clone()
	}
	t.mu.Unlock()
	return names
}
