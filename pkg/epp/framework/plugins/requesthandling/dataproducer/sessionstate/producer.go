/*
Copyright 2026 The Kubernetes Authors.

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

// Package sessionstate provides a plugin that tracks agentic session
// history and publishes it before flow control for session-aware plugins.
package sessionstate

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/common/duration"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
)

const (
	defaultEvictionTTL           = time.Hour
	defaultEvictionSweepInterval = 5 * time.Minute
)

// Parameters configures idle session eviction.
type Parameters struct {
	// EvictionTTLSeconds is the maximum idle time before session state is removed.
	// Zero disables eviction.
	EvictionTTLSeconds float64 `json:"evictionTtlSeconds,omitempty"`
	// EvictionSweepSeconds is how often idle session state is scanned.
	EvictionSweepSeconds float64 `json:"evictionSweepSeconds,omitempty"`
}

func (p Parameters) validate() error {
	if p.EvictionTTLSeconds < 0 {
		return fmt.Errorf("evictionTtlSeconds must be >= 0, got %v", p.EvictionTTLSeconds)
	}
	if p.EvictionTTLSeconds > 0 {
		if err := duration.ValidateSeconds("evictionTtlSeconds", p.EvictionTTLSeconds); err != nil {
			return err
		}
	}
	return duration.ValidateSeconds("evictionSweepSeconds", p.EvictionSweepSeconds)
}

var (
	_ fwkrh.RequestHeaderProcessor = &Producer{}
	_ fwkrh.DataProducer           = &Producer{}
	_ fwkrh.PreRequest             = &Producer{}
	_ fwkrh.ResponseBodyProcessor  = &Producer{}
	_ fwkrh.RequestAbandoned       = &Producer{}
	_ fwkplugin.ConsumerPlugin     = &Producer{}
	_ fwkplugin.Reloadable         = &Producer{}
)

type sessionCore struct {
	ctx           context.Context
	registry      SessionStateRegistry
	mu            sync.Mutex
	evictionTTL   time.Duration
	sweepInterval time.Duration
	reconfigCh    chan struct{}
	running       bool
}

func (c *sessionCore) config() (time.Duration, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.evictionTTL, c.sweepInterval
}

func (c *sessionCore) runEviction() {
	var (
		ticker      *time.Ticker
		tickCh      <-chan time.Time
		activeSweep time.Duration
	)
	stopTicker := func() {
		if ticker != nil {
			ticker.Stop()
			ticker = nil
			tickCh = nil
			activeSweep = 0
		}
	}
	defer stopTicker()

	reconfigure := func() {
		ttl, sweep := c.config()
		if ttl <= 0 || sweep <= 0 {
			stopTicker()
			return
		}
		if ticker == nil {
			ticker = time.NewTicker(sweep)
			tickCh = ticker.C
			activeSweep = sweep
		} else if sweep != activeSweep {
			ticker.Reset(sweep)
			activeSweep = sweep
		}
	}

	reconfigure()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.reconfigCh:
			reconfigure()
		case now := <-tickCh:
			ttl, _ := c.config()
			if ttl > 0 {
				c.registry.EvictIdle(now, ttl)
			}
		}
	}
}

// Producer tracks session history within one EPP instance.
type Producer struct {
	typedName fwkplugin.TypedName
	dk        fwkplugin.DataKey
	core      *sessionCore
}

func decodeAndValidateParameters(name string, rawParameters *json.Decoder) (time.Duration, time.Duration, error) {
	params := Parameters{
		EvictionTTLSeconds:   defaultEvictionTTL.Seconds(),
		EvictionSweepSeconds: defaultEvictionSweepInterval.Seconds(),
	}
	if rawParameters != nil {
		if err := rawParameters.Decode(&params); err != nil {
			return 0, 0, fmt.Errorf("invalid config for %s plugin %q: %w", SessionStateProducerType, name, err)
		}
	}
	if err := params.validate(); err != nil {
		return 0, 0, fmt.Errorf("%s plugin %q: %w", SessionStateProducerType, name, err)
	}
	evictionTTL := time.Duration(params.EvictionTTLSeconds * float64(time.Second))
	sweepInterval := time.Duration(params.EvictionSweepSeconds * float64(time.Second))
	return evictionTTL, sweepInterval, nil
}

// Factory builds a session-state producer.
func Factory(name string, rawParameters *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
	evictionTTL, sweepInterval, err := decodeAndValidateParameters(name, rawParameters)
	if err != nil {
		return nil, err
	}
	var ctx context.Context
	if handle != nil {
		ctx = handle.Context()
	}
	core := &sessionCore{
		ctx:           ctx,
		evictionTTL:   evictionTTL,
		sweepInterval: sweepInterval,
		reconfigCh:    make(chan struct{}, 1),
	}
	if ctx != nil && evictionTTL > 0 {
		core.running = true
		go core.runEviction()
	}
	return &Producer{
		typedName: fwkplugin.TypedName{Type: SessionStateProducerType, Name: name},
		dk:        SessionStateDataKey.WithNonEmptyProducerName(name),
		core:      core,
	}, nil
}

// Reload validates updated eviction parameters and shares the existing session
// registry and sweeper goroutine across configuration generations.
func (p *Producer) Reload(rawParameters *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, fwkplugin.CommitFunc, error) {
	newTTL, newSweep, err := decodeAndValidateParameters(p.typedName.Name, rawParameters)
	if err != nil {
		return nil, nil, err
	}
	var reloadCtx context.Context
	if handle != nil {
		reloadCtx = handle.Context()
	}
	core := p.core
	next := &Producer{
		typedName: p.typedName,
		dk:        p.dk,
		core:      core,
	}
	return next, func() {
		core.mu.Lock()
		if core.ctx == nil && reloadCtx != nil {
			core.ctx = reloadCtx
		}
		core.evictionTTL = newTTL
		core.sweepInterval = newSweep
		if newTTL > 0 && !core.running && core.ctx != nil {
			core.running = true
			core.mu.Unlock()
			go core.runEviction()
			return
		}
		running := core.running
		core.mu.Unlock()

		if running {
			select {
			case core.reconfigCh <- struct{}{}:
			default:
			}
		}
	}, nil
}

// TypedName returns the type and name of the plugin.
func (p *Producer) TypedName() fwkplugin.TypedName {
	return p.typedName
}

// Produces declares the SessionState request attribute written by this producer.
func (p *Producer) Produces() map[fwkplugin.DataKey]any {
	return map[fwkplugin.DataKey]any{p.dk: SessionState{}}
}

// Consumes declares agent identity as a required input. The agent-identity
// plugin is intentionally not a default producer, so operators must enable an
// identity provider explicitly rather than having one auto-created.
func (p *Producer) Consumes() fwkplugin.DataDependencies {
	return fwkplugin.DataDependencies{
		Required: map[fwkplugin.DataKey]any{agentidentity.AgentIdentityKey: ""},
	}
}

// RequestHeader marks the session as seen and publishes its state before flow
// control. The attribute resolves on every read, so a request waiting in a
// queue observes turns and responses recorded for the session in the meantime.
// The session is not evicted while the request is pending.
func (p *Producer) RequestHeader(_ context.Context, request *fwksched.InferenceRequest) error {
	identity, ok := readAgentIdentity(request)
	if !ok {
		return nil
	}
	obs := p.core.registry.observe(identity, request.RequestID)
	request.PutAttribute(p.dk, &fwksched.DynamicRequestAttribute{Get: func() any { return obs.state() }})
	return nil
}

// Produce is a no-op: RequestHeader already published the session state.
func (p *Producer) Produce(context.Context, *fwksched.InferenceRequest, []fwksched.Endpoint) error {
	return nil
}

// RequestAbandoned ends the pending state of a request that leaves before
// PreRequest, for example when flow control rejects it.
func (p *Producer) RequestAbandoned(_ context.Context, request *fwksched.InferenceRequest) {
	if request == nil {
		return
	}
	p.core.registry.ReleasePending(request.RequestID)
}

// PreRequest records one dispatched turn. A request counts once even when
// several profiles run.
func (p *Producer) PreRequest(_ context.Context, request *fwksched.InferenceRequest, _ *fwksched.SchedulingResult) error {
	identity, ok := readAgentIdentity(request)
	if !ok {
		return nil
	}

	p.core.registry.RecordDispatch(identity, request.RequestID)
	return nil
}

// ResponseBody updates session counters after the response lifecycle ends.
// Only naturally completed responses contribute completion and token totals.
func (p *Producer) ResponseBody(
	_ context.Context,
	request *fwksched.InferenceRequest,
	response *fwkrh.Response,
	_ *fwkdl.EndpointMetadata,
) {
	if response == nil || !response.EndOfStream {
		return
	}
	identity, ok := readAgentIdentity(request)
	if !ok {
		return
	}

	var cachedTokens int64
	if details := response.Usage.PromptTokenDetails; details != nil {
		cachedTokens = int64(details.CachedTokens)
	}
	p.core.registry.RecordResponse(
		identity,
		response.TerminationCause == fwkrh.TerminationCauseNatural,
		TurnUsage{
			InputTokens:  int64(response.Usage.PromptTokens),
			OutputTokens: int64(response.Usage.CompletionTokens),
			CachedTokens: cachedTokens,
		},
	)
}

func readAgentIdentity(request *fwksched.InferenceRequest) (string, bool) {
	if request == nil {
		return "", false
	}
	identity, ok := fwksched.ReadRequestAttribute[string](request, agentidentity.AgentIdentityKey)
	return identity, ok && identity != ""
}
