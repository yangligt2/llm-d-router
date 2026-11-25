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

// Package programaware implements a flow-control fairness policy that
// schedules per-program queues using a swappable scoring strategy.
package programaware

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/common/duration"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

const ProgramAwarePluginType = "program-aware-fairness"

// enqueueTimeAttributeKey is the per-request attribute under which Pick
// stashes the flow-control enqueue timestamp for PreRequest to read back.
var enqueueTimeAttributeKey = plugin.NewDataKey("enqueue-time", ProgramAwarePluginType)

type Config struct {
	Strategy             string  `json:"strategy,omitempty"`
	EvictionTTLSeconds   float64 `json:"evictionTtlSeconds,omitempty"`
	EvictionSweepSeconds float64 `json:"evictionSweepSeconds,omitempty"`

	LASWeightService   float64 `json:"lasWeightService,omitempty"`
	LASWeightHeadWait  float64 `json:"lasWeightHeadWait,omitempty"`
	LASHalfLifeSeconds float64 `json:"lasHalfLifeSeconds,omitempty"`

	TurnPriorityTimeWeight        float64 `json:"turnPriorityTimeWeight,omitempty"`
	TurnPriorityInactivitySeconds float64 `json:"turnPriorityInactivitySeconds,omitempty"`
	SessionStateProducerName      string  `json:"sessionStateProducerName,omitempty"`
}

func DefaultConfig() Config {
	return Config{
		Strategy:             "las",
		EvictionTTLSeconds:   3600,
		EvictionSweepSeconds: 300,
		LASWeightService:     0.8,
		LASWeightHeadWait:    0.2,
		LASHalfLifeSeconds:   60,

		TurnPriorityTimeWeight:        0.05,
		TurnPriorityInactivitySeconds: 120,
	}
}

func (c Config) validate() error {
	if c.EvictionTTLSeconds < 0 {
		return fmt.Errorf("evictionTtlSeconds must be >= 0, got %v", c.EvictionTTLSeconds)
	}
	if c.EvictionTTLSeconds > 0 {
		if err := duration.ValidateSeconds("evictionTtlSeconds", c.EvictionTTLSeconds); err != nil {
			return err
		}
	}
	if err := duration.ValidateSeconds("evictionSweepSeconds", c.EvictionSweepSeconds); err != nil {
		return err
	}
	if c.LASWeightService < 0 {
		return fmt.Errorf("lasWeightService must be >= 0, got %v", c.LASWeightService)
	}
	if c.LASWeightHeadWait < 0 {
		return fmt.Errorf("lasWeightHeadWait must be >= 0, got %v", c.LASWeightHeadWait)
	}
	if c.LASHalfLifeSeconds < 0 {
		return fmt.Errorf("lasHalfLifeSeconds must be >= 0, got %v", c.LASHalfLifeSeconds)
	}
	if c.TurnPriorityTimeWeight < 0 {
		return fmt.Errorf("turnPriorityTimeWeight must be >= 0, got %v", c.TurnPriorityTimeWeight)
	}
	if c.TurnPriorityInactivitySeconds < 0 {
		return fmt.Errorf("turnPriorityInactivitySeconds must be >= 0, got %v", c.TurnPriorityInactivitySeconds)
	}
	return nil
}

var (
	_ flowcontrol.FairnessPolicy  = &ProgramAwarePlugin{}
	_ fwkrh.PreRequest            = &ProgramAwarePlugin{}
	_ fwkrh.ResponseBodyProcessor = &ProgramAwarePlugin{}
	_ plugin.StateDumper          = &ProgramAwarePlugin{}
	_ plugin.ProducerPlugin       = &ProgramAwarePlugin{}
	_ plugin.ConsumerPlugin       = &ProgramAwarePlugin{}
	_ plugin.Reloadable           = &ProgramAwarePlugin{}
)

func decodeConfig(name string, parameters *json.Decoder) (Config, error) {
	cfg := DefaultConfig()
	if parameters != nil {
		if err := parameters.Decode(&cfg); err != nil {
			return Config{}, fmt.Errorf("invalid config for %s plugin %q: %w", ProgramAwarePluginType, name, err)
		}
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("%s plugin %q: %w", ProgramAwarePluginType, name, err)
	}
	return cfg, nil
}

func ProgramAwarePluginFactory(name string, parameters *json.Decoder, handle plugin.Handle) (plugin.Plugin, error) {
	cfg, err := decodeConfig(name, parameters)
	if err != nil {
		return nil, err
	}
	strategy, err := newStrategy(cfg)
	if err != nil {
		return nil, fmt.Errorf("%s plugin %q: %w", ProgramAwarePluginType, name, err)
	}
	var ctx context.Context
	if handle != nil {
		ctx = handle.Context()
	}
	sweep := time.Duration(cfg.EvictionSweepSeconds * float64(time.Second))
	ttl := time.Duration(cfg.EvictionTTLSeconds * float64(time.Second))
	core := newProgramCore(ctx, sweep, ttl, strategy)
	p := &ProgramAwarePlugin{name: name, strategy: strategy, core: core}
	if handle != nil {
		if reg := handle.Metrics(); reg != nil {
			for _, c := range GetCollectors() {
				if err := registerCollector(reg, c); err != nil {
					return nil, fmt.Errorf("%s plugin %q: registering metrics: %w", ProgramAwarePluginType, name, err)
				}
			}
			for _, c := range strategy.Collectors() {
				if err := registerCollector(reg, c); err != nil {
					return nil, fmt.Errorf("%s plugin %q: registering metrics: %w", ProgramAwarePluginType, name, err)
				}
			}
		}
		if ttl > 0 && ctx != nil {
			core.running = true
			go core.runEviction()
		}
	}
	return p, nil
}

func registerCollector(reg prometheus.Registerer, c prometheus.Collector) error {
	err := reg.Register(c)
	if err == nil {
		return nil
	}
	var already prometheus.AlreadyRegisteredError
	if errors.As(err, &already) && already.ExistingCollector == c {
		return nil
	}
	return err
}

type programCore struct {
	ctx            context.Context
	programMetrics sync.Map // key: program ID (string), value: *ProgramMetrics

	mu            sync.Mutex
	evictionTTL   time.Duration
	sweepInterval time.Duration
	strategy      Strategy
	reconfigCh    chan struct{}
	running       bool
}

func newProgramCore(ctx context.Context, sweepInterval, evictionTTL time.Duration, strategy Strategy) *programCore {
	return &programCore{
		ctx:           ctx,
		evictionTTL:   evictionTTL,
		sweepInterval: sweepInterval,
		strategy:      strategy,
		reconfigCh:    make(chan struct{}, 1),
	}
}

func (c *programCore) reconfigure(ctx context.Context, sweepInterval, evictionTTL time.Duration, strategy Strategy) {
	c.mu.Lock()
	if c.ctx == nil && ctx != nil {
		c.ctx = ctx
	}
	c.sweepInterval = sweepInterval
	c.evictionTTL = evictionTTL
	c.strategy = strategy
	startLoop := evictionTTL > 0 && !c.running && c.ctx != nil
	if startLoop {
		c.running = true
	}
	c.mu.Unlock()

	if startLoop {
		go c.runEviction()
		return
	}
	select {
	case c.reconfigCh <- struct{}{}:
	default:
	}
}

func (c *programCore) snapshotEviction() (time.Duration, time.Duration, Strategy) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sweepInterval, c.evictionTTL, c.strategy
}

func (c *programCore) runEviction() {
	var (
		ticker   *time.Ticker
		tickCh   <-chan time.Time
		curSweep time.Duration
	)
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()

	configureTicker := func() {
		sweep, ttl, _ := c.snapshotEviction()
		if ttl <= 0 || sweep <= 0 {
			if ticker != nil {
				ticker.Stop()
				ticker = nil
			}
			tickCh = nil
			curSweep = 0
			return
		}
		if ticker == nil {
			ticker = time.NewTicker(sweep)
			tickCh = ticker.C
			curSweep = sweep
			return
		}
		if sweep != curSweep {
			ticker.Reset(sweep)
			curSweep = sweep
		}
		tickCh = ticker.C
	}

	configureTicker()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.reconfigCh:
			configureTicker()
		case <-tickCh:
			_, ttl, strategy := c.snapshotEviction()
			if ttl > 0 {
				c.evictIdle(ttl, strategy)
			}
		}
	}
}

func (c *programCore) evictIdle(ttl time.Duration, strategy Strategy) {
	now := time.Now()
	c.programMetrics.Range(func(key, value any) bool {
		m, ok := value.(*ProgramMetrics)
		if !ok {
			c.evictKey(key, strategy)
			return true
		}
		if m.InFlight() != 0 {
			return true
		}
		if now.Sub(m.LastCompletionTime()) <= ttl {
			return true
		}
		c.evictKey(key, strategy)
		return true
	})
}

func (c *programCore) evictKey(key any, strategy Strategy) {
	c.programMetrics.Delete(key)
	if id, ok := key.(string); ok {
		if strategy != nil {
			strategy.EvictProgram(id)
		}
		DeleteSharedSeries(id)
	}
}

type ProgramAwarePlugin struct {
	name     string
	strategy Strategy

	core     *programCore
	lazyCore atomic.Pointer[programCore]
}

func (p *ProgramAwarePlugin) getCore() *programCore {
	if p.core != nil {
		return p.core
	}
	if c := p.lazyCore.Load(); c != nil {
		return c
	}
	fresh := &programCore{
		strategy:   p.strategy,
		reconfigCh: make(chan struct{}, 1),
	}
	if p.lazyCore.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return p.lazyCore.Load()
}

// Reload validates updated parameters without mutating live state, preserving per-program
// metrics across strategy changes and sharing LAS service history when LAS stays active.
func (p *ProgramAwarePlugin) Reload(parameters *json.Decoder, handle plugin.Handle) (plugin.Plugin, plugin.CommitFunc, error) {
	cfg, err := decodeConfig(p.name, parameters)
	if err != nil {
		return nil, nil, err
	}
	prevLAS, wasLAS := p.strategy.(*LASStrategy)
	var sharedLASStore *lasStore
	if wasLAS {
		sharedLASStore = prevLAS.lasStore()
	}
	nextStrategy, err := newStrategyWithStore(cfg, sharedLASStore)
	if err != nil {
		return nil, nil, fmt.Errorf("%s plugin %q: %w", ProgramAwarePluginType, p.name, err)
	}
	_, isLAS := nextStrategy.(*LASStrategy)
	if !wasLAS && isLAS && handle != nil {
		if reg := handle.Metrics(); reg != nil {
			for _, c := range nextStrategy.Collectors() {
				if err := registerCollector(reg, c); err != nil {
					return nil, nil, fmt.Errorf("%s plugin %q: registering metrics: %w", ProgramAwarePluginType, p.name, err)
				}
			}
		}
	}

	core := p.getCore()
	next := &ProgramAwarePlugin{
		name:     p.name,
		strategy: nextStrategy,
		core:     core,
	}

	newSweep := time.Duration(cfg.EvictionSweepSeconds * float64(time.Second))
	newTTL := time.Duration(cfg.EvictionTTLSeconds * float64(time.Second))
	var handleCtx context.Context
	if handle != nil {
		handleCtx = handle.Context()
	}

	commit := func() {
		if wasLAS && !isLAS {
			attainedServiceTokens.Reset()
		}
		core.reconfigure(handleCtx, newSweep, newTTL, nextStrategy)
	}
	return next, commit, nil
}

func (p *ProgramAwarePlugin) TypedName() plugin.TypedName {
	return plugin.TypedName{Type: ProgramAwarePluginType, Name: p.name}
}

// Produces declares the enqueue time Pick stashes on the request for this
// plugin's own PreRequest to read back.
func (p *ProgramAwarePlugin) Produces() map[plugin.DataKey]any {
	return map[plugin.DataKey]any{enqueueTimeAttributeKey: time.Time{}}
}

// Consumes declares the request data the configured strategy reads.
func (p *ProgramAwarePlugin) Consumes() plugin.DataDependencies {
	return p.getStrategy().Consumes()
}

// fairnessDumpState is the sanitized snapshot returned by DumpState. Program IDs
// come from a user-controlled request header, so they are omitted; only these
// bounded aggregates are reported.
type fairnessDumpState struct {
	TotalPrograms int     `json:"totalPrograms"`
	TotalInFlight int64   `json:"totalInFlight"`
	FairnessIndex float64 `json:"fairnessIndex"`
}

// DumpState reports aggregate fairness health: how many programs are tracked,
// the total in-flight requests across them, and Jain's fairness index. Per-program
// IDs are deliberately excluded because they are user-controlled and high-cardinality.
// All three values come from a single pass over the program map.
func (p *ProgramAwarePlugin) DumpState() (json.RawMessage, error) {
	var totalPrograms int
	var totalInFlight int64
	var sum, sumSq, n float64
	p.getCore().programMetrics.Range(func(_, value any) bool {
		totalPrograms++
		m, ok := value.(*ProgramMetrics)
		if !ok {
			return true
		}
		totalInFlight += m.InFlight()
		if m.WaitCount() > 0 {
			x := m.AverageWaitTime()
			sum += x
			sumSq += x * x
			n++
		}
		return true
	})
	return json.Marshal(fairnessDumpState{
		TotalPrograms: totalPrograms,
		TotalInFlight: totalInFlight,
		FairnessIndex: jainFairnessIndex(sum, sumSq, n),
	})
}

// getStrategy falls back to a default LAS strategy for zero-value plugin
// instances constructed in tests.
func (p *ProgramAwarePlugin) getStrategy() Strategy {
	if p.strategy == nil {
		s, _ := newStrategy(DefaultConfig())
		return s
	}
	return p.strategy
}

func (p *ProgramAwarePlugin) getOrCreateMetrics(programID string) *ProgramMetrics {
	core := p.getCore()
	if a, ok := core.programMetrics.Load(programID); ok {
		if m, ok := a.(*ProgramMetrics); ok {
			return m
		}
	}
	// Seed lastCompletionTime so a program seen but never completing still
	// becomes evictable after ttl.
	fresh := &ProgramMetrics{lastCompletionTime: time.Now()}
	actual, _ := core.programMetrics.LoadOrStore(programID, fresh)
	if m, ok := actual.(*ProgramMetrics); ok {
		return m
	}
	core.programMetrics.Store(programID, fresh)
	return fresh
}

func programIDFor(req *fwksched.InferenceRequest) string {
	if req == nil || req.FairnessID == "" {
		return reqcommon.DefaultFairnessID
	}
	return req.FairnessID
}

func (p *ProgramAwarePlugin) NewState(_ context.Context) any { return nil }

func (p *ProgramAwarePlugin) Pick(_ context.Context, band flowcontrol.PriorityBandAccessor) (flowcontrol.FlowQueueAccessor, error) {
	if band == nil {
		return nil, nil //nolint:nilnil
	}

	// IterateQueues visits only active (non-empty) queues. That is sufficient: attained-service
	// decay is time-anchored inside the strategy, so an idle program's service ages out without its
	// queue being visited.
	infos := make(map[string]QueueInfo)
	band.IterateQueues(func(queue flowcontrol.FlowQueueAccessor) bool {
		if queue == nil {
			return true
		}
		id := queue.FlowKey().ID
		infos[id] = QueueInfo{
			Queue:   queue,
			Metrics: p.getOrCreateMetrics(id),
			Len:     queue.Len(),
		}
		return true
	})

	best := p.getStrategy().Pick(band.Priority(), infos)

	// Stash the selected item's enqueue time on the request so PreRequest
	// can compute the queue wait time. Attribute lifetime tracks the
	// request, so abandoned requests cannot leak.
	if best != nil {
		if head := best.Peek(); head != nil {
			if req := head.OriginalRequest().InferenceRequest(); req != nil {
				req.PutAttribute(enqueueTimeAttributeKey, head.EnqueueTime())
			}
		}
	}

	fairnessIndex.Set(p.computeFairnessIndex())
	return best, nil
}

func (p *ProgramAwarePlugin) PreRequest(_ context.Context, request *fwksched.InferenceRequest, _ *fwksched.SchedulingResult) error {
	if request == nil {
		return nil
	}
	id := programIDFor(request)
	metrics := p.getOrCreateMetrics(id)

	enqueueTime, _ := fwksched.ReadRequestAttribute[time.Time](request, enqueueTimeAttributeKey)
	metrics.RecordDispatched(enqueueTime)
	setProgramGauge(avgWaitTimeMs, id, metrics.AverageWaitTime())

	p.getStrategy().OnPreRequest(metrics, request)
	return nil
}

// ResponseBody acts on the final stream chunk only; intermediate chunks are
// no-ops.
func (p *ProgramAwarePlugin) ResponseBody(_ context.Context, request *fwksched.InferenceRequest, response *fwkrh.Response, _ *datalayer.EndpointMetadata) {
	if request == nil || response == nil || !response.EndOfStream {
		return
	}
	id := programIDFor(request)
	metrics := p.getOrCreateMetrics(id)

	p.getStrategy().OnCompleted(metrics, request, response)
	metrics.RecordCompletion(time.Now())
}

// evictIdle is best-effort: a request landing strictly after the gate can
// recreate a freshly-deleted entry via getOrCreateMetrics.
func (p *ProgramAwarePlugin) evictIdle(ttl time.Duration) {
	p.getCore().evictIdle(ttl, p.getStrategy())
}

func (p *ProgramAwarePlugin) evictKey(key any) {
	p.getCore().evictKey(key, p.getStrategy())
}

// jainFairnessIndex returns Jain's fairness index for the given sum, sum of
// squares, and count of per-program wait observations. It is 1.0 (perfectly
// fair) when fewer than two programs have observations.
func jainFairnessIndex(sum, sumSq, n float64) float64 {
	if n <= 1 || sumSq == 0 {
		return 1.0
	}
	return (sum * sum) / (n * sumSq)
}

// computeFairnessIndex returns Jain's Fairness Index over the average wait
// time per program. Programs with no wait observations are skipped.
func (p *ProgramAwarePlugin) computeFairnessIndex() float64 {
	var sum, sumSq, n float64
	p.getCore().programMetrics.Range(func(_, value any) bool {
		m, ok := value.(*ProgramMetrics)
		if !ok {
			return true
		}
		if m.WaitCount() == 0 {
			return true
		}
		x := m.AverageWaitTime()
		sum += x
		sumSq += x * x
		n++
		return true
	})
	return jainFairnessIndex(sum, sumSq, n)
}
