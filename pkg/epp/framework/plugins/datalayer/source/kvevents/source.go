// Copyright 2025 The llm-d Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kvevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"sync"

	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/log"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	sourcenotifications "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/notifications"
	events "github.com/llm-d/llm-d-router/pkg/kvevents"
	"github.com/llm-d/llm-d-router/pkg/kvevents/engineadapter"
)

const PluginType = "kv-events-source"

// consumer is a bound EventConsumer and the plugin that bound it.
type consumer struct {
	id    uint64
	owner plugin.TypedName
	events.EventConsumer
}

// Source shares one ordered, decoded event stream among the consumers that
// plugins bind to it. It follows endpoint lifecycle events as an extractor of
// the endpoint-notification-source and opens one subscriber per matching
// endpoint.
type Source struct {
	typedName       plugin.TypedName
	ctx             context.Context
	config          *events.Config
	selector        labels.Selector
	pool            *events.Pool
	subscribers     *events.SubscriberManager
	mu              sync.RWMutex
	started         bool
	staging         bool
	nextConsumerID  uint64
	consumers       []consumer
	stagedConsumers []consumer
	// resyncMu guards resyncs. Each endpoint's entry is read and written by
	// the pool worker that owns the endpoint.
	resyncMu sync.Mutex
	resyncs  map[string]*resyncState
}

// resyncState tracks the consumers of one endpoint that dropped their state
// on a continuous stream.
type resyncState struct {
	// pending consumers failed and wait for the next resync.
	pending map[uint64]bool
	// active consumers receive the running resync's rebuilt batches.
	active map[uint64]bool
	// skipThrough is the last shared sequence each resynced consumer's
	// rebuild covers.
	skipThrough map[uint64]uint64
}

// delivers reports whether consumer id receives the batch from source.
func (r *resyncState) delivers(id uint64, source events.EventSource) bool {
	if r == nil {
		return !source.Resync
	}
	if source.Resync {
		return r.active[id]
	}
	if through, ok := r.skipThrough[id]; ok {
		if source.Sequence <= through {
			return false
		}
		delete(r.skipThrough, id)
	}
	return true
}

var (
	_ fwkdl.EndpointExtractor = &Source{}
	_ fwkdl.Registrant        = &Source{}
	_ plugin.StateDumper      = &Source{}
	_ events.EventConsumer    = &Source{}
)

func Factory(name string, parameters *json.Decoder, handle plugin.Handle) (plugin.Plugin, error) {
	cfg := events.DefaultConfig()
	if parameters != nil {
		if err := parameters.Decode(cfg); err != nil {
			return nil, fmt.Errorf("parse %s config: %w", PluginType, err)
		}
	}
	return New(handle.Context(), name, cfg)
}

func New(ctx context.Context, name string, cfg *events.Config) (*Source, error) {
	if cfg == nil || !cfg.DiscoverPods || cfg.PodDiscoveryConfig == nil || cfg.ZMQEndpoint != "" {
		return nil, errors.New("kv-events-source requires per-endpoint pod discovery without a global zmqEndpoint")
	}
	if cfg.PodDiscoveryConfig.SocketPort <= 0 {
		return nil, fmt.Errorf("kv-events-source socketPort must be positive, got %d", cfg.PodDiscoveryConfig.SocketPort)
	}
	selector, err := labels.Parse(cfg.PodDiscoveryConfig.PodLabelSelector)
	if err != nil {
		return nil, fmt.Errorf("parse pod label selector: %w", err)
	}
	adapter, err := engineadapter.NewAdapter(cfg.EngineType)
	if err != nil {
		return nil, err
	}
	s := &Source{typedName: plugin.TypedName{Type: PluginType, Name: name}, ctx: ctx, config: cfg, selector: selector}
	s.pool, err = events.NewConsumerPool(cfg, adapter, s)
	if err != nil {
		return nil, err
	}
	s.subscribers = events.NewSubscriberManager(s.pool)
	s.pool.Start(ctx)
	go func() {
		<-ctx.Done()
		s.subscribers.Shutdown(ctx)
		s.pool.Shutdown(ctx)
	}()
	return s, nil
}

func (s *Source) TypedName() plugin.TypedName { return s.typedName }

// RegisterDependencies subscribes the source to endpoint lifecycle events.
func (s *Source) RegisterDependencies(r fwkdl.Registrar) error {
	return r.Register(fwkdl.PendingRegistration{
		Owner:      s.typedName,
		SourceType: sourcenotifications.EndpointNotificationSourceType,
		Extractor:  s,
		DefaultSource: sourcenotifications.NewEndpointDataSource(
			sourcenotifications.EndpointNotificationSourceType, sourcenotifications.EndpointNotificationSourceType),
	})
}

// AddConsumer delivers every endpoint's decoded stream to c. Consumers bind
// before endpoint discovery starts or during a staged configuration reload;
// owner names the binding plugin in errors and in the state dump.
func (s *Source) AddConsumer(owner plugin.TypedName, c events.EventConsumer) error {
	if c == nil {
		return fmt.Errorf("%s bound a nil KV event consumer", owner)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.staging {
		s.nextConsumerID++
		s.stagedConsumers = append(s.stagedConsumers, consumer{id: s.nextConsumerID, owner: owner, EventConsumer: c})
		return nil
	}
	if s.started {
		return fmt.Errorf("%s bound a KV event consumer after endpoint discovery started", owner)
	}
	s.nextConsumerID++
	s.consumers = append(s.consumers, consumer{id: s.nextConsumerID, owner: owner, EventConsumer: c})
	return nil
}

// BeginConsumerStage opens a candidate consumer staging session on a live Source
// so newly constructed consumers in a reload candidate can bind without mutating
// active event delivery.
func (s *Source) BeginConsumerStage() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.staging = true
	s.stagedConsumers = nil
}

// AbortConsumerStage discards any consumers staged since BeginConsumerStage.
func (s *Source) AbortConsumerStage() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.staging = false
	s.stagedConsumers = nil
}

// CommitConsumerStage atomically reconciles bound consumers for a committed reload.
// Consumers whose owner core is in retainedOwners and was not replaced during staging
// keep their existing consumer ID and resync state; newly staged consumers are added
// and marked pending for resync across active subscribers.
func (s *Source) CommitConsumerStage(retainedOwners map[plugin.TypedName]bool) {
	s.mu.Lock()
	staged := s.stagedConsumers
	s.staging = false
	s.stagedConsumers = nil

	stagedOwners := make(map[plugin.TypedName]bool, len(staged))
	for _, c := range staged {
		stagedOwners[c.owner] = true
	}

	removedIDs := make(map[uint64]bool)
	next := make([]consumer, 0, len(s.consumers)+len(staged))
	for _, c := range s.consumers {
		if retainedOwners[c.owner] && !stagedOwners[c.owner] {
			next = append(next, c)
		} else {
			removedIDs[c.id] = true
		}
	}
	addedIDs := make([]uint64, 0, len(staged))
	for _, c := range staged {
		next = append(next, c)
		addedIDs = append(addedIDs, c.id)
	}
	s.consumers = next

	var sourceEndpoints []string
	if s.started && len(addedIDs) > 0 && s.subscribers != nil {
		sourceEndpoints = s.subscribers.ActiveSourceEndpoints()
	}

	if len(removedIDs) > 0 || len(sourceEndpoints) > 0 {
		s.resyncMu.Lock()
		for _, state := range s.resyncs {
			for id := range removedIDs {
				delete(state.pending, id)
				delete(state.active, id)
				delete(state.skipThrough, id)
			}
		}
		for _, ep := range sourceEndpoints {
			state := s.resyncStateLocked(ep, true)
			for _, id := range addedIDs {
				state.pending[id] = true
			}
		}
		s.resyncMu.Unlock()
	}
	s.mu.Unlock()

	for _, ep := range sourceEndpoints {
		s.subscribers.RequestResync(ep)
	}
}

// maxDumpSubscribers bounds the DumpState payload on large deployments.
const maxDumpSubscribers = 100

type sourceState struct {
	Subscribers      []string `json:"subscribers"`
	TotalSubscribers int      `json:"totalSubscribers"`
	MaxSubscribers   int      `json:"maxSubscribers"`
	Consumers        []string `json:"consumers"`
}

// DumpState reports the endpoints with an active subscriber, sorted and
// capped, and the plugins with a bound consumer.
func (s *Source) DumpState() (json.RawMessage, error) {
	ids, _ := s.subscribers.GetActiveSubscribers()
	sort.Strings(ids)
	total := len(ids)
	if total > maxDumpSubscribers {
		ids = ids[:maxDumpSubscribers]
	}
	s.mu.RLock()
	consumers := make([]string, 0, len(s.consumers))
	for _, c := range s.consumers {
		consumers = append(consumers, c.owner.String())
	}
	s.mu.RUnlock()
	return json.Marshal(sourceState{
		Subscribers: ids, TotalSubscribers: total, MaxSubscribers: maxDumpSubscribers, Consumers: consumers,
	})
}

// Extract opens a subscriber for an endpoint that matches the selector and
// removes it when the endpoint is deleted or stops matching.
func (s *Source) Extract(ctx context.Context, event fwkdl.EndpointEvent) error {
	// Consumers run under the read lock, so only the first event takes the
	// write lock.
	s.mu.RLock()
	started := s.started
	s.mu.RUnlock()
	if !started {
		s.mu.Lock()
		s.started = true
		s.mu.Unlock()
	}
	meta := event.Endpoint.GetMetadata()
	if meta == nil || meta.ID.Name == "" {
		return nil
	}
	key := meta.ID.String()
	if event.Type == fwkdl.EventDelete || !s.selector.Matches(labels.Set(meta.Labels)) {
		s.subscribers.RemoveSubscriber(ctx, key)
		return nil
	}
	if meta.Address == "" {
		return nil
	}
	cfg := s.config.PodDiscoveryConfig
	socket := func(port int) string {
		return "tcp://" + net.JoinHostPort(meta.Address, strconv.Itoa(port+meta.GetRankIndex()))
	}
	replay, snapshot := "", ""
	if port := cfg.EffectiveReplayPort(); port > 0 {
		replay = socket(port)
	}
	if cfg.SnapshotSocketPort > 0 {
		snapshot = socket(cfg.SnapshotSocketPort)
	}
	return s.subscribers.EnsureSubscriber(s.ctx, key, fmt.Sprintf("%s:%s", meta.Address, meta.Port),
		socket(cfg.SocketPort), replay, snapshot, s.config.TopicFilter, true)
}

func consumerKey(index int, c consumer) uint64 {
	if c.id != 0 {
		return c.id
	}
	if index <= 0 {
		return uint64(1) << 63
	}
	return (uint64(1) << 63) | uint64(index)
}

// ProcessEvents delivers a batch to every consumer. A resync batch reaches
// only the consumers being resynced, which skip shared batches the rebuild
// covers.
func (s *Source) ProcessEvents(ctx context.Context, source events.EventSource, batch events.EventBatch) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	state := s.resyncState(source.Endpoint, false)
	for i, c := range s.consumers {
		cid := consumerKey(i, c)
		if !state.delivers(cid, source) {
			continue
		}
		if err := invoke(func() error { return c.ProcessEvents(ctx, source, batch) }); err != nil {
			log.FromContext(ctx).Error(err, "KV event consumer failed", "consumer", c.owner, "endpoint", source.Endpoint)
			if resetErr := invoke(func() error { return c.Reset(ctx, source) }); resetErr != nil {
				log.FromContext(ctx).Error(resetErr, "KV event consumer reset failed", "consumer", c.owner, "endpoint", source.Endpoint)
			}
			// The stream is continuous, so the subscriber sees no gap; the
			// reset consumer gets its state back from a rebuild of the endpoint.
			// It leaves a running resync, whose earlier batches it dropped.
			state = s.resyncState(source.Endpoint, true)
			delete(state.active, cid)
			delete(state.skipThrough, cid)
			state.pending[cid] = true
			s.subscribers.RequestResync(source.Endpoint)
		}
	}
	return nil
}

// Reset resets every consumer of the endpoint. A resync reset resets the
// consumers that requested the resync and starts delivering the rebuild to
// them. An aborted resync resets the consumers that hold its partial rebuild
// and returns them to pending.
func (s *Source) Reset(ctx context.Context, source events.EventSource) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var targets map[uint64]bool
	if source.Resync {
		state := s.resyncState(source.Endpoint, true)
		if source.ResyncAborted {
			targets, state.active = state.active, map[uint64]bool{}
		} else {
			targets, state.active, state.pending = state.pending, state.pending, map[uint64]bool{}
		}
		for id := range targets {
			if source.ResyncAborted {
				state.pending[id] = true
				delete(state.skipThrough, id)
			} else {
				state.skipThrough[id] = source.Sequence
			}
		}
	} else {
		s.resyncMu.Lock()
		delete(s.resyncs, source.Endpoint)
		s.resyncMu.Unlock()
	}
	var errs []error
	for i, c := range s.consumers {
		cid := consumerKey(i, c)
		if source.Resync && !targets[cid] {
			continue
		}
		if err := invoke(func() error { return c.Reset(ctx, source) }); err != nil {
			errs = append(errs, fmt.Errorf("reset %s: %w", c.owner, err))
		}
	}
	return errors.Join(errs...)
}

// resyncState returns the endpoint's resync state, creating it when create
// is set.
func (s *Source) resyncState(endpoint string, create bool) *resyncState {
	s.resyncMu.Lock()
	defer s.resyncMu.Unlock()
	return s.resyncStateLocked(endpoint, create)
}

func (s *Source) resyncStateLocked(endpoint string, create bool) *resyncState {
	state := s.resyncs[endpoint]
	if state == nil && create {
		if s.resyncs == nil {
			s.resyncs = map[string]*resyncState{}
		}
		state = &resyncState{pending: map[uint64]bool{}, active: map[uint64]bool{}, skipThrough: map[uint64]uint64{}}
		s.resyncs[endpoint] = state
	}
	return state
}

func invoke(fn func() error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("KV event consumer panicked: %v", value)
		}
	}()
	return fn()
}
