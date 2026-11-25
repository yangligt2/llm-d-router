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
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

// delegatingCollector forwards Describe and Collect to an atomically swappable
// target collector so per-instance GaugeVec and custom scrape-time collectors
// can be replaced across reloads without unregister/register gaps or descriptor
// collisions on the process-wide Prometheus registry.
type delegatingCollector struct {
	target atomic.Pointer[prometheus.Collector]
}

func newDelegatingCollector(initial prometheus.Collector) *delegatingCollector {
	d := &delegatingCollector{}
	d.Store(initial)
	return d
}

func (d *delegatingCollector) Store(c prometheus.Collector) {
	d.target.Store(&c)
}

func (d *delegatingCollector) Load() prometheus.Collector {
	ptr := d.target.Load()
	if ptr == nil {
		return nil
	}
	return *ptr
}

func (d *delegatingCollector) Describe(ch chan<- *prometheus.Desc) {
	if c := d.Load(); c != nil {
		c.Describe(ch)
	}
}

func (d *delegatingCollector) Collect(ch chan<- prometheus.Metric) {
	if c := d.Load(); c != nil {
		c.Collect(ch)
	}
}

type managedCollectorEntry struct {
	ownerPlugin string
	currentRaw  prometheus.Collector
	delegator   *delegatingCollector // nil when backed directly by a pre-existing singleton on baseReg
	singleton   bool
}

type stagedCollector struct {
	sig               string
	pluginName        string
	raw               prometheus.Collector
	delegator         *delegatingCollector
	newlyRegisteredOn bool
	singleton         bool
}

// MetricsManager isolates plugin Prometheus collector registrations across
// configuration generations so Stage failures leave the active registry
// untouched and reloaded per-instance collectors swap atomically on Commit.
type MetricsManager struct {
	mu      sync.Mutex
	baseReg prometheus.Registerer
	entries map[string]*managedCollectorEntry // descriptor signature -> entry
}

// NewMetricsManager wraps baseReg for multi-generation plugin metric management.
func NewMetricsManager(baseReg prometheus.Registerer) *MetricsManager {
	return &MetricsManager{
		baseReg: baseReg,
		entries: make(map[string]*managedCollectorEntry),
	}
}

// StageSession tracks collector registrations performed during a single
// candidate generation's Stage phase.
type StageSession struct {
	mgr             *MetricsManager
	mu              sync.Mutex
	retainedPlugins map[string]bool
	stagedBySig     map[string]*stagedCollector
	aborted         bool
	committed       bool
}

// BeginStage starts a new isolated Stage metric session.
func (m *MetricsManager) BeginStage() *StageSession {
	if m == nil || m.baseReg == nil {
		return nil
	}
	return &StageSession{
		mgr:             m,
		retainedPlugins: make(map[string]bool),
		stagedBySig:     make(map[string]*stagedCollector),
	}
}

// MarkPluginRetained records that pluginName was reused or reloaded in-place
// without re-registering its collectors, keeping its owned collector entries active.
func (s *StageSession) MarkPluginRetained(pluginName string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.retainedPlugins[pluginName] = true
	s.mu.Unlock()
}

// Scope returns a fwkplugin.MetricsRecorder scoped to pluginName for this Stage.
func (s *StageSession) Scope(pluginName string) fwkplugin.MetricsRecorder {
	if s == nil {
		return nil
	}
	return &pluginMetricsScope{
		session:    s,
		pluginName: pluginName,
	}
}

// Commit atomically activates all collectors staged in this session.
func (s *StageSession) Commit() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.committed || s.aborted {
		s.mu.Unlock()
		return
	}
	s.committed = true
	staged := make([]*stagedCollector, 0, len(s.stagedBySig))
	for _, sc := range s.stagedBySig {
		staged = append(staged, sc)
	}
	s.mu.Unlock()

	s.mgr.mu.Lock()
	defer s.mgr.mu.Unlock()
	for _, sc := range staged {
		if sc.delegator != nil {
			sc.delegator.Store(sc.raw)
		}
		s.mgr.entries[sc.sig] = &managedCollectorEntry{
			ownerPlugin: sc.pluginName,
			currentRaw:  sc.raw,
			delegator:   sc.delegator,
			singleton:   sc.singleton,
		}
	}
}

// Abort rolls back any newly registered delegators from a failed Stage.
func (s *StageSession) Abort() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.committed || s.aborted {
		s.mu.Unlock()
		return
	}
	s.aborted = true
	var toUnregister []*delegatingCollector
	for _, sc := range s.stagedBySig {
		if sc.newlyRegisteredOn && sc.delegator != nil {
			toUnregister = append(toUnregister, sc.delegator)
		}
	}
	s.mu.Unlock()

	for _, del := range toUnregister {
		s.mgr.baseReg.Unregister(del)
	}
}

// PruneUnreferenced unregisters non-singleton delegating collectors whose owner
// plugin is not present in livePlugins.
func (m *MetricsManager) PruneUnreferenced(livePlugins map[string]bool) {
	if m == nil || m.baseReg == nil {
		return
	}
	var toUnregister []*delegatingCollector
	m.mu.Lock()
	for sig, entry := range m.entries {
		if entry.singleton || livePlugins[entry.ownerPlugin] {
			continue
		}
		if entry.delegator != nil {
			toUnregister = append(toUnregister, entry.delegator)
		}
		delete(m.entries, sig)
	}
	m.mu.Unlock()

	for _, del := range toUnregister {
		m.baseReg.Unregister(del)
	}
}

type pluginMetricsScope struct {
	session    *StageSession
	pluginName string
}

func (p *pluginMetricsScope) Register(c prometheus.Collector) error {
	return p.session.register(p.pluginName, c)
}

func (p *pluginMetricsScope) MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		if err := p.Register(c); err != nil {
			panic(err)
		}
	}
}

func (p *pluginMetricsScope) Unregister(c prometheus.Collector) bool {
	descs := describeCollector(c)
	sig := descriptorSignature(descs)
	if sig == "" {
		return p.session.mgr.baseReg.Unregister(c)
	}
	p.session.mu.Lock()
	if sc, ok := p.session.stagedBySig[sig]; ok && sc.pluginName == p.pluginName {
		delete(p.session.stagedBySig, sig)
		p.session.mu.Unlock()
		if sc.newlyRegisteredOn && sc.delegator != nil {
			p.session.mgr.baseReg.Unregister(sc.delegator)
		}
		return true
	}
	p.session.mu.Unlock()
	return false
}

func (s *StageSession) register(pluginName string, c prometheus.Collector) error {
	descs := describeCollector(c)
	sig := descriptorSignature(descs)
	if sig == "" {
		return s.mgr.baseReg.Register(c)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if prevStaged, exists := s.stagedBySig[sig]; exists {
		if prevStaged.raw == c {
			return nil
		}
		return prometheus.AlreadyRegisteredError{
			ExistingCollector: prevStaged.raw,
			NewCollector:      c,
		}
	}

	s.mgr.mu.Lock()
	existing, hasExisting := s.mgr.entries[sig]
	s.mgr.mu.Unlock()

	if hasExisting {
		// Exact same collector pointer: package-level singleton collector.
		if existing.currentRaw == c {
			s.stagedBySig[sig] = &stagedCollector{
				sig:        sig,
				pluginName: existing.ownerPlugin,
				raw:        c,
				delegator:  existing.delegator,
				singleton:  true,
			}
			return nil
		}

		// Monotonic accumulators (Counter/Histogram/Summary) shared via registerOrReuse
		// expect AlreadyRegisteredError carrying the existing collector so counts are preserved.
		if isMonotonicAccumulator(existing.currentRaw) && isMonotonicAccumulator(c) {
			return prometheus.AlreadyRegisteredError{
				ExistingCollector: existing.currentRaw,
				NewCollector:      c,
			}
		}

		// Collision with another plugin retained in this candidate generation.
		if existing.ownerPlugin != pluginName && s.retainedPlugins[existing.ownerPlugin] {
			return prometheus.AlreadyRegisteredError{
				ExistingCollector: existing.currentRaw,
				NewCollector:      c,
			}
		}

		// Same plugin (or a plugin replacing a removed owner) staging a new per-instance
		// GaugeVec or custom Collector: stage into the existing delegator without mutating live scrapes yet.
		if existing.delegator != nil {
			s.stagedBySig[sig] = &stagedCollector{
				sig:        sig,
				pluginName: pluginName,
				raw:        c,
				delegator:  existing.delegator,
			}
			return nil
		}
	}

	del := newDelegatingCollector(c)
	if err := s.mgr.baseReg.Register(del); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			if already.ExistingCollector == c {
				s.stagedBySig[sig] = &stagedCollector{
					sig:        sig,
					pluginName: pluginName,
					raw:        c,
					singleton:  true,
				}
				return nil
			}
			if prevDel, ok := already.ExistingCollector.(*delegatingCollector); ok {
				prevRaw := prevDel.Load()
				if prevRaw == c {
					s.stagedBySig[sig] = &stagedCollector{
						sig:        sig,
						pluginName: pluginName,
						raw:        c,
						delegator:  prevDel,
						singleton:  true,
					}
					return nil
				}
				if isMonotonicAccumulator(prevRaw) && isMonotonicAccumulator(c) {
					return prometheus.AlreadyRegisteredError{
						ExistingCollector: prevRaw,
						NewCollector:      c,
					}
				}
				// Re-bind an orphaned delegator from an earlier Runner in the same process.
				s.stagedBySig[sig] = &stagedCollector{
					sig:        sig,
					pluginName: pluginName,
					raw:        c,
					delegator:  prevDel,
				}
				return nil
			}
			return prometheus.AlreadyRegisteredError{
				ExistingCollector: already.ExistingCollector,
				NewCollector:      c,
			}
		}
		return err
	}

	s.stagedBySig[sig] = &stagedCollector{
		sig:               sig,
		pluginName:        pluginName,
		raw:               c,
		delegator:         del,
		newlyRegisteredOn: true,
	}
	return nil
}

func isMonotonicAccumulator(c prometheus.Collector) bool {
	switch c.(type) {
	case *prometheus.GaugeVec, prometheus.Gauge:
		// prometheus.Gauge satisfies the prometheus.Counter method set (Inc/Add),
		// so Gauge must be matched before Counter.
		return false
	case *prometheus.CounterVec, prometheus.Counter,
		*prometheus.SummaryVec, *prometheus.HistogramVec,
		// prometheus.Histogram and prometheus.Summary share the identical
		// {Metric; Collector; Observe(float64)} method set, so matching one matches both.
		prometheus.Histogram:
		return true
	default:
		return false
	}
}

func describeCollector(c prometheus.Collector) []*prometheus.Desc {
	ch := make(chan *prometheus.Desc, 16)
	go func() {
		c.Describe(ch)
		close(ch)
	}()
	var descs []*prometheus.Desc
	for d := range ch {
		if d != nil {
			descs = append(descs, d)
		}
	}
	return descs
}

func descriptorSignature(descs []*prometheus.Desc) string {
	if len(descs) == 0 {
		return ""
	}
	parts := make([]string, len(descs))
	for i, d := range descs {
		parts[i] = d.String()
	}
	slices.Sort(parts)
	return strings.Join(parts, "\x00")
}
