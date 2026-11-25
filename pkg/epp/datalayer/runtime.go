/*
Copyright 2025 The Kubernetes Authors.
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

package datalayer

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
)

var (
	ErrSourceTypeCollision    = errors.New("source type registered across variants")
	ErrDuplicateExtractorType = errors.New("duplicate extractor type configured for the same source")
	ErrNoDefaultProducer      = errors.New("no default producer found for missing data key")
	ErrUnresolvedDataKeys     = errors.New("required data keys remain unproduced after default producer resolution")
)

type sourceVariant string

const (
	variantPolling      sourceVariant = "polling"
	variantNotification sourceVariant = "notification"
	variantEndpoint     sourceVariant = "endpoint"
)

type liveEndpoint struct {
	ctx      context.Context
	endpoint fwkdl.Endpoint
}

type boundNotificationController struct {
	reconciler  *notificationReconciler
	initialSync *notificationInitialSync
}

// Runtime manages data sources, extractors, their mapping, and endpoint lifecycle.
type Runtime struct {
	basePollingInterval time.Duration
	pollingInterval     time.Duration

	stateMu      sync.RWMutex
	dispatchers  *pollingDispatchers
	notification *notificationManager
	endpoint     *endpointManager
	extractors   *extractorMap

	crossReplicaPub         *crossReplicaPublisher
	crossReplicaSyncStarted bool

	servingCtx         context.Context
	mgr                ctrl.Manager
	startedSyncers     map[fwkdl.CrossReplicaStarter]struct{}
	startedPollers     map[fwkdl.StartablePollingSource]struct{}
	boundNotifications map[schema.GroupVersionKind]*boundNotificationController

	endpointsMu         sync.Mutex
	liveEndpoints       map[types.NamespacedName]liveEndpoint
	activeExtractorKeys map[string]struct{}

	notificationSyncMu sync.RWMutex
	// notificationSyncs remains nil until Start has registered every source.
	notificationSyncs []*notificationInitialSync

	pendingMu            sync.Mutex
	pendingRegistrations []fwkdl.PendingRegistration // code-registered (source-type, extractor) pairs, resolved by Configure()

	collectors *collectorManager // per-endpoint poller, keyed by namespaced name
	logger     logr.Logger       // Set in Configure; used where no context is available (e.g. ReleaseEndpoint).
}

const (
	defaultRefreshInterval = 50 * time.Millisecond
)

// NewRuntime creates a new Runtime with the given polling interval.
// If duration is <= defaultRefreshInterval, uses defaultRefreshInterval.
func NewRuntime(pollingInterval time.Duration) *Runtime {
	interval := defaultRefreshInterval
	if pollingInterval > defaultRefreshInterval {
		interval = pollingInterval
	}
	return &Runtime{
		basePollingInterval: interval,
		pollingInterval:     interval,
		dispatchers:         newPollingDispatchers(),
		notification:        newNotificationManager(),
		endpoint:            newEndpointManager(),
		extractors:          newExtractorMap(),
		startedSyncers:      make(map[fwkdl.CrossReplicaStarter]struct{}),
		startedPollers:      make(map[fwkdl.StartablePollingSource]struct{}),
		boundNotifications:  make(map[schema.GroupVersionKind]*boundNotificationController),
		liveEndpoints:       make(map[types.NamespacedName]liveEndpoint),
		activeExtractorKeys: make(map[string]struct{}),
		collectors:          newCollectorManager(),
		logger:              logr.Discard(),
	}
}

// Configure is called to transform the configuration information into the Runtime's
// internal fields.
func (r *Runtime) Configure(cfg *Config, logger logr.Logger) error {
	r.pendingMu.Lock()
	pending := make([]fwkdl.PendingRegistration, len(r.pendingRegistrations))
	copy(pending, r.pendingRegistrations)
	r.pendingMu.Unlock()

	plan, err := r.compile(cfg, pending, logger, nil)
	if err != nil {
		return err
	}
	if err := applyPlanPollingExtractors(plan); err != nil {
		return err
	}

	r.stateMu.Lock()
	r.logger = logger
	r.pollingInterval = plan.pollingInterval
	r.dispatchers = plan.dispatchers
	r.notification = plan.notification
	r.endpoint = plan.endpoint
	r.extractors = plan.extractors
	r.crossReplicaPub = plan.crossReplicaPub
	r.activeExtractorKeys = plan.extractorKeys
	r.stateMu.Unlock()
	return nil
}

// Register stores a pending source/extractor dependency declared by a plugin.
// Called by plugins implementing Registrant.RegisterDependencies() before Configure() runs.
func (r *Runtime) Register(reg fwkdl.PendingRegistration) error {
	if reg.Extractor == nil {
		return fmt.Errorf("plugin %s: PendingRegistration.Extractor must not be nil", reg.Owner)
	}
	r.pendingMu.Lock()
	r.pendingRegistrations = append(r.pendingRegistrations, reg)
	r.pendingMu.Unlock()
	return nil
}

// Start is called to enable the Runtime to start processing data collection. It wires
// Kubernetes notifications into the manager, starts cross-replica syncing and starts
// the background work of polling sources that have any.
func (r *Runtime) Start(ctx context.Context, mgr ctrl.Manager) error {
	r.stateMu.Lock()
	r.servingCtx = ctx
	r.mgr = mgr
	r.stateMu.Unlock()

	r.notificationSyncMu.Lock()
	r.notificationSyncs = nil
	r.notificationSyncMu.Unlock()

	if err := r.StartCrossReplicaSync(ctx); err != nil {
		return err
	}

	if err := r.StartPollingSources(ctx); err != nil {
		return err
	}

	notificationSyncs := make([]*notificationInitialSync, 0, r.notification.Count())
	err := r.notification.ForEach(func(srcName string, src fwkdl.NotificationSource) error {
		var extractors []fwkdl.NotificationExtractor
		if rawExts, ok := r.extractors.Get(srcName); ok {
			extractors = make([]fwkdl.NotificationExtractor, len(rawExts))
			for i, e := range rawExts {
				extractors[i] = e.(fwkdl.NotificationExtractor)
			}
		}
		reconciler, initialSync, err := bindNotificationController(src, extractors, mgr, false)
		if err != nil {
			return fmt.Errorf("failed to bind notification source %s: %w", src.TypedName(), err)
		}
		r.stateMu.Lock()
		if r.boundNotifications == nil {
			r.boundNotifications = make(map[schema.GroupVersionKind]*boundNotificationController)
		}
		r.boundNotifications[src.GVK()] = &boundNotificationController{
			reconciler:  reconciler,
			initialSync: initialSync,
		}
		r.stateMu.Unlock()
		notificationSyncs = append(notificationSyncs, initialSync)
		return nil
	})
	if err != nil {
		return err
	}

	r.notificationSyncMu.Lock()
	r.notificationSyncs = notificationSyncs
	r.notificationSyncMu.Unlock()
	return nil
}

// StartPollingSources starts any configured StartablePollingSource instances not yet started.
func (r *Runtime) StartPollingSources(ctx context.Context) error {
	r.stateMu.Lock()
	if r.servingCtx == nil {
		r.servingCtx = ctx
	}
	var toStart []fwkdl.StartablePollingSource
	for _, d := range r.dispatchers.Dispatchers() {
		if id, ok := d.(*intervalDispatcher); ok {
			d = id.PollingDispatcher
		}
		if s, ok := d.(fwkdl.StartablePollingSource); ok {
			if !r.isPollerStartedLocked(s) {
				toStart = append(toStart, s)
			}
		}
	}
	r.stateMu.Unlock()

	for _, s := range toStart {
		if err := s.Start(ctx); err != nil {
			return fmt.Errorf("failed to start polling source %s: %w", s.TypedName(), err)
		}
		r.stateMu.Lock()
		r.markPollerStartedLocked(s)
		r.stateMu.Unlock()
	}
	return nil
}

// CheckReady reports readiness after Start has registered every notification
// source and each source has processed its initial Kubernetes events.
func (r *Runtime) CheckReady() error {
	r.notificationSyncMu.RLock()
	defer r.notificationSyncMu.RUnlock()

	if r.notificationSyncs == nil {
		return errors.New("notification sources have not been initialized")
	}
	for _, initialSync := range r.notificationSyncs {
		if !initialSync.hasSynced() {
			return fmt.Errorf("notification source %s has not processed its initial events", initialSync.tracker.Name())
		}
	}
	return nil
}

func (*Runtime) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "datalayer", Name: "runtime"}
}

// StartCrossReplicaSync starts the configured cross-replica syncer, when it
// implements CrossReplicaStarter, and the shared cross-replica publishing loop.
func (r *Runtime) StartCrossReplicaSync(ctx context.Context) error {
	r.stateMu.Lock()
	if r.servingCtx == nil {
		r.servingCtx = ctx
	}
	r.crossReplicaSyncStarted = true
	pub := r.crossReplicaPub
	var starter fwkdl.CrossReplicaStarter
	if pub != nil {
		if st, ok := pub.syncer.(fwkdl.CrossReplicaStarter); ok {
			if !r.isSyncerStartedLocked(st) {
				starter = st
			}
		}
	}
	r.stateMu.Unlock()

	if pub == nil {
		return nil
	}
	if starter != nil {
		if err := starter.Start(ctx); err != nil {
			return fmt.Errorf("failed to start cross-replica syncer: %w", err)
		}
		r.stateMu.Lock()
		r.markSyncerStartedLocked(starter)
		r.stateMu.Unlock()
	}
	pub.start(ctx)
	return nil
}

// NewEndpoint sets up data polling on the provided endpoint.
func (r *Runtime) NewEndpoint(ctx context.Context, endpointMetadata *fwkdl.EndpointMetadata) fwkdl.Endpoint {
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()

	logger, _ := logr.FromContext(ctx)
	logger = logger.WithValues("endpoint", endpointMetadata.GetID())

	endpoint := fwkdl.NewEndpoint(endpointMetadata, nil)

	dispatchers := cloneEndpointDispatchersMap(r.dispatchers)
	key := endpointMetadata.GetID()
	// The collector is registered before the cross-replica publisher: a
	// ReleaseEndpoint of the same endpoint holds the collector until it has
	// deleted the registration, so an overlapping NewEndpoint is rejected here
	// and never re-registers the endpoint with the publisher mid-release.
	var collector *Collector
	if len(dispatchers) > 0 {
		collector = NewCollector()
		if !r.collectors.Register(key, collector) {
			logger.V(logging.DEFAULT).Info("collector already running for endpoint", "endpoint", key)
			return nil
		}
		ticker := NewTimeTicker(r.pollingInterval)
		if err := collector.Start(ctx, ticker, endpoint, dispatchers); err != nil {
			logger.Error(err, "failed to start collector for endpoint", "endpoint", key)
			r.collectors.Remove(key)
			return nil
		}
	}
	if r.crossReplicaPub != nil && !r.crossReplicaPub.registerEndpoint(key) {
		logger.V(logging.DEFAULT).Info("endpoint already registered for cross-replica publishing", "endpoint", key)
		if collector != nil {
			r.collectors.Remove(key)
			collector.Stop()
		}
		return nil
	}
	if len(dispatchers) == 0 {
		logger.Info("No polling sources configured, creating endpoint without collector")
	}

	r.endpointsMu.Lock()
	if r.liveEndpoints == nil {
		r.liveEndpoints = make(map[types.NamespacedName]liveEndpoint)
	}
	r.liveEndpoints[key] = liveEndpoint{ctx: ctx, endpoint: endpoint}
	r.endpointsMu.Unlock()

	r.dispatchEndpointEvent(ctx, logger, fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: endpoint})

	return endpoint
}

// ReleaseEndpoint terminates polling for data on the given endpoint.
func (r *Runtime) ReleaseEndpoint(ep fwkdl.Endpoint) {
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()

	key := ep.GetMetadata().GetID()
	r.endpointsMu.Lock()
	delete(r.liveEndpoints, key)
	r.endpointsMu.Unlock()

	if r.crossReplicaPub != nil {
		_, err := r.crossReplicaPub.delete(context.Background(), key)
		if err != nil {
			r.logger.Error(err, "failed to delete cross-replica state", "endpoint", key)
		}
	}
	if collector, ok := r.collectors.Remove(key); ok {
		collector.Stop()
	}
	r.dispatchEndpointEvent(context.Background(), r.logger, fwkdl.EndpointEvent{Type: fwkdl.EventDelete, Endpoint: ep})
}

// UpdateEndpoint dispatches an add/update lifecycle event for an existing endpoint.
func (r *Runtime) UpdateEndpoint(ctx context.Context, ep fwkdl.Endpoint) {
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()

	key := ep.GetMetadata().GetID()
	r.endpointsMu.Lock()
	if _, ok := r.liveEndpoints[key]; ok {
		r.liveEndpoints[key] = liveEndpoint{ctx: ctx, endpoint: ep}
	}
	r.endpointsMu.Unlock()

	logger, _ := logr.FromContext(ctx)
	logger = logger.WithValues("endpoint", key)
	r.dispatchEndpointEvent(ctx, logger, fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: ep})
}

// runRecoveredExtractor invokes one extractor under panic recovery, mirroring
// the http source's runExtractor: a panic is converted into an error carrying
// the stack in the log, so the caller's existing failure handling (counting,
// logging, and on the notification path retry via the reconciler) applies
// uniformly. Notification events are one-shot, so unlike the polling path a
// swallowed panic would permanently lose the event; returning the wrapped
// error keeps panics retryable exactly like ordinary extract failures.
func runRecoveredExtractor(logger logr.Logger, sourceType, extractorType string, extract func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error(fmt.Errorf("%v", r), "extractor panicked",
				"source", sourceType, "extractor", extractorType, "stack", string(debug.Stack()))
			err = fmt.Errorf("extractor panicked: %v", r)
		}
	}()
	return extract()
}

// dispatchEndpointEvent routes an endpoint lifecycle event to all registered
// EndpointSources and their extractors.
func (r *Runtime) dispatchEndpointEvent(ctx context.Context, logger logr.Logger, event fwkdl.EndpointEvent) {
	if r.endpoint.IsEmpty() {
		return
	}
	r.endpoint.Range(func(srcName string, src fwkdl.EndpointSource) bool {
		processed, err := src.NotifyEndpoint(ctx, event)
		if err != nil {
			logger.Error(err, "endpoint source failed to process event", "source", srcName)
			return true
		}
		if processed == nil {
			return true
		}

		exts, ok := r.extractors.Get(srcName)
		if !ok {
			return true
		}
		for _, ext := range exts {
			if epExt, ok := ext.(fwkdl.EndpointExtractor); ok {
				if err := runRecoveredExtractor(logger, src.TypedName().Type, ext.TypedName().Type, func() error {
					return epExt.Extract(ctx, *processed)
				}); err != nil {
					metrics.RecordDataLayerExtractError(src.TypedName().Type, ext.TypedName().Type)
					logger.Error(err, "endpoint extractor failed", "extractor", ext.TypedName())
				}
				if r.crossReplicaPub != nil {
					r.crossReplicaPub.handleEndpointEvent(ctx, *processed, ext)
				}
			}
		}
		return true
	})
}

// validateSourceExtractors enforces config-time invariants on the extractors
// declared for a source: duplicate Type detection, disallowed-type rejection,
// and variant-specific contracts (NotificationExtractor + GVK match for
// NotificationSources; EndpointExtractor for EndpointSources). Compile-time
// Extractor[T] dispatch replaces the prior reflect-based input/output checks.
//
// src is plugin.Plugin to accommodate PollingDispatcher (not a DataSource);
// dispatcher.AppendExtractor enforces its own typed contract.
func (r *Runtime) validateSourceExtractors(src fwkplugin.Plugin, extractors []fwkplugin.Plugin) error {
	seenTypes := make(map[string]struct{}, len(extractors))
	for _, ext := range extractors {
		extType := ext.TypedName().Type
		if _, dup := seenTypes[extType]; dup {
			return fmt.Errorf("%w: source=%s, extractor type=%s",
				ErrDuplicateExtractorType, src.TypedName().String(), extType)
		}
		seenTypes[extType] = struct{}{}
	}

	for _, ext := range extractors {
		if notifySrc, ok := src.(fwkdl.NotificationSource); ok {
			notifyExt, ok := ext.(fwkdl.NotificationExtractor)
			if !ok {
				return fmt.Errorf("notification source %s requires a NotificationExtractor; extractor %s does not implement it",
					src.TypedName(), ext.TypedName())
			}
			if notifySrc.GVK().String() != notifyExt.GVK().String() {
				return fmt.Errorf("extractor %s GVK %s does not match source %s GVK %s",
					ext.TypedName(), notifyExt.GVK(), src.TypedName(), notifySrc.GVK())
			}
		}
		if _, ok := src.(fwkdl.EndpointSource); ok {
			if _, ok := ext.(fwkdl.EndpointExtractor); !ok {
				return fmt.Errorf("endpoint source %s requires an EndpointExtractor; extractor %s does not implement it",
					src.TypedName(), ext.TypedName())
			}
		}
	}
	return nil
}

// gvk enforces per-Configure-call GVK uniqueness for NotificationSources.
type gvk struct {
	seen map[string]string // gvk -> registered source name
}

func newGvk() *gvk {
	return &gvk{seen: make(map[string]string)}
}

// Check rejects src if its GVK has already been seen by this tracker.
func (g *gvk) Check(src fwkdl.NotificationSource) error {
	key := src.GVK().String()
	if existing, ok := g.seen[key]; ok {
		return fmt.Errorf("duplicate notification source GVK %s: already used by source %s, cannot add %s",
			key, existing, src.TypedName().String())
	}
	g.seen[key] = src.TypedName().Name
	return nil
}

// findUnique returns the single matching source across hits.
// Returns ErrSourceTypeCollision if more than one hit is present.
func findUnique(sourceType string, hits ...sourceHit) (sourceHit, error) {
	var matched sourceHit
	for _, h := range hits {
		if h.src == nil {
			continue
		}
		if matched.src != nil {
			return sourceHit{}, fmt.Errorf("%w: %q in %s (%s) and %s (%s)",
				ErrSourceTypeCollision, sourceType,
				matched.variant, matched.name,
				h.variant, h.name)
		}
		matched = h
	}
	return matched, nil
}

var _ EndpointFactory = (*Runtime)(nil)
var _ fwkdl.Registrar = (*Runtime)(nil)
var _ fwkplugin.ReadinessChecker = (*Runtime)(nil)
