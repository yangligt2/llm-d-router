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

package datalayer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
)

const readinessPollInterval = 25 * time.Millisecond

// OwnerTokenFunc returns a stable identity token for a named plugin across
// reloads (for example its shared state core address), or "" when unknown.
type OwnerTokenFunc func(pluginName string) string

type plannedExtractorEntry struct {
	plugin     fwkplugin.Plugin
	lineageKey string
}

// CompiledPlan holds a validated, side-effect-free data layer configuration plan
// ready to be warmed, verified, and atomically committed onto a live Runtime.
type CompiledPlan struct {
	pollingInterval        time.Duration
	dispatchers            *pollingDispatchers
	notification           *notificationManager
	endpoint               *endpointManager
	extractors             *extractorMap
	pollingExtractors      map[string][]fwkplugin.Plugin
	preAppendedPollers     map[string]bool
	endpointExtractors     map[string][]plannedExtractorEntry
	notificationExtractors map[string][]plannedExtractorEntry
	extractorKeys          map[string]struct{}
	crossReplicaPub        *crossReplicaPublisher

	newlyBoundGVKs   []schema.GroupVersionKind
	newlyStartedSync fwkdl.CrossReplicaStarter
}

// Compile validates cfg and pending registrations into a CompiledPlan without
// mutating active Runtime state or live reused polling dispatchers.
func (r *Runtime) Compile(
	cfg *Config,
	pending []fwkdl.PendingRegistration,
	logger logr.Logger,
	ownerToken OwnerTokenFunc,
) (*CompiledPlan, error) {
	return r.compile(cfg, pending, logger, ownerToken)
}

// RecordInitialOwnerTokens updates the lineage keys of the initial configured
// generation using ownerToken so reused wrapper extractors are recognized on reload.
func (r *Runtime) RecordInitialOwnerTokens(cfg *Config, logger logr.Logger, ownerToken OwnerTokenFunc) {
	if ownerToken == nil {
		return
	}
	r.pendingMu.Lock()
	pending := slices.Clone(r.pendingRegistrations)
	r.pendingMu.Unlock()

	plan, err := r.compile(cfg, pending, logr.Discard(), ownerToken)
	if err != nil {
		logger.V(logging.DEBUG).Info("skipping initial extractor token seed", "err", err)
		return
	}
	r.stateMu.Lock()
	r.activeExtractorKeys = plan.extractorKeys
	r.stateMu.Unlock()
}

func (r *Runtime) compile(
	cfg *Config,
	pending []fwkdl.PendingRegistration,
	logger logr.Logger,
	ownerToken OwnerTokenFunc,
) (*CompiledPlan, error) {
	hasPending := len(pending) > 0
	if (cfg == nil || len(cfg.Sources) == 0) && !hasPending {
		return nil, errors.New("data layer enabled but no data sources configured")
	}

	numSources := 0
	if cfg != nil {
		numSources = len(cfg.Sources)
	}
	logger.Info("Configuring datalayer runtime", "numSources", numSources)

	pollingInterval := r.basePollingInterval
	if pollingInterval <= 0 {
		pollingInterval = defaultRefreshInterval
	}
	if cfg != nil {
		for _, srcCfg := range cfg.Sources {
			if disp, ok := srcCfg.Plugin.(fwkdl.PollingDispatcher); ok {
				if iv := disp.Interval(); iv > 0 && iv < pollingInterval {
					pollingInterval = iv
				}
			}
		}
		if pollingInterval < defaultRefreshInterval {
			pollingInterval = defaultRefreshInterval
		}
	}

	r.stateMu.RLock()
	activeDisps := r.dispatchers.Dispatchers()
	mgr := r.mgr
	boundGVKs := make(map[schema.GroupVersionKind]bool, len(r.boundNotifications))
	for gvk := range r.boundNotifications {
		boundGVKs[gvk] = true
	}
	r.stateMu.RUnlock()

	isActivePoller := func(raw fwkdl.PollingDispatcher) bool {
		for _, existing := range activeDisps {
			if unwrapPollingDispatcher(existing) == raw {
				return true
			}
		}
		return false
	}

	dispatchers := newPollingDispatchers()
	notification := newNotificationManager()
	endpoint := newEndpointManager()
	extractors := newExtractorMap()
	pollingExtractors := make(map[string][]fwkplugin.Plugin)
	preAppendedPollers := make(map[string]bool)
	endpointExtractors := make(map[string][]plannedExtractorEntry)
	notificationExtractors := make(map[string][]plannedExtractorEntry)
	extractorKeys := make(map[string]struct{})

	boundTypes := make(map[string]map[string]struct{})
	markBound := func(srcName, extType string) {
		if boundTypes[srcName] == nil {
			boundTypes[srcName] = make(map[string]struct{})
		}
		boundTypes[srcName][extType] = struct{}{}
	}

	stagePollingExtractor := func(src fwkplugin.Plugin, ext fwkplugin.Plugin) error {
		srcName := src.TypedName().Name
		rawDisp := unwrapPollingDispatcher(src.(fwkdl.PollingDispatcher))
		if reconf, ok := rawDisp.(fwkdl.ReconfigurablePollingDispatcher); ok {
			if err := reconf.ValidateExtractor(ext); err != nil {
				return err
			}
		} else if !isActivePoller(rawDisp) {
			if err := rawDisp.AppendExtractor(ext); err != nil {
				return err
			}
			preAppendedPollers[srcName] = true
		}
		pollingExtractors[srcName] = append(pollingExtractors[srcName], ext)
		return nil
	}

	recordEventExtractor := func(matchedSrc fwkplugin.Plugin, srcName string, ownerName string, ext fwkplugin.Plugin) {
		extractors.Append(srcName, ext)
		switch ns := matchedSrc.(type) {
		case fwkdl.NotificationSource:
			key := buildExtractorLineageKey(variantNotification, ns.GVK().String(), ownerName, ext, ownerToken)
			notificationExtractors[srcName] = append(notificationExtractors[srcName], plannedExtractorEntry{
				plugin:     ext,
				lineageKey: key,
			})
			extractorKeys[key] = struct{}{}
		case fwkdl.EndpointSource:
			key := buildExtractorLineageKey(variantEndpoint, srcName, ownerName, ext, ownerToken)
			endpointExtractors[srcName] = append(endpointExtractors[srcName], plannedExtractorEntry{
				plugin:     ext,
				lineageKey: key,
			})
			extractorKeys[key] = struct{}{}
		}
	}

	gvk := newGvk()
	if cfg != nil {
		for _, srcCfg := range cfg.Sources {
			src := srcCfg.Plugin
			srcName := src.TypedName().Name

			logger.V(logging.DEFAULT).Info("Processing source", "source", srcName, "numExtractors", len(srcCfg.Extractors))
			if err := r.validateSourceExtractors(src, srcCfg.Extractors); err != nil {
				return nil, err
			}

			if disp, ok := src.(fwkdl.PollingDispatcher); ok {
				period, err := periodTicks(disp.Interval(), pollingInterval)
				if err != nil {
					return nil, fmt.Errorf("source %s: %w", srcName, err)
				}
				if requested := disp.Interval(); requested > 0 {
					effective := time.Duration(period) * pollingInterval
					if effective != requested {
						logger.Info("source interval rounded to nearest base-tick multiple",
							"source", srcName, "requested", requested, "effective", effective)
					}
				}
				src = newIntervalDispatcher(disp, period)
			}

			if err := registerPlanSource(src, gvk, dispatchers, notification, endpoint); err != nil {
				return nil, err
			}

			if _, ok := src.(fwkdl.PollingDispatcher); ok {
				pollingExtractors[srcName] = nil
				for _, ext := range srcCfg.Extractors {
					if err := stagePollingExtractor(src, ext); err != nil {
						return nil, fmt.Errorf("dispatcher %s rejected extractor %s: %w",
							src.TypedName(), ext.TypedName(), err)
					}
					markBound(srcName, ext.TypedName().Type)
				}
			} else {
				for _, ext := range srcCfg.Extractors {
					recordEventExtractor(src, srcName, ext.TypedName().Name, ext)
					markBound(srcName, ext.TypedName().Type)
				}
			}

			extractorNames := make([]string, len(srcCfg.Extractors))
			for i, ext := range srcCfg.Extractors {
				extractorNames[i] = ext.TypedName().String()
			}
			logger.V(logging.DEFAULT).Info("Source configured", "source", srcName, "extractors", extractorNames)
		}
	}

	if err := validatePlanNoCrossVariantCollisions(dispatchers, notification, endpoint); err != nil {
		return nil, err
	}

	for _, reg := range pending {
		var gvkFilter *schema.GroupVersionKind
		if ns, ok := reg.DefaultSource.(fwkdl.NotificationSource); ok {
			sourceGVK := ns.GVK()
			gvkFilter = &sourceGVK
		}
		srcName, matchedSrc, err := findPlanSourceByType(reg.SourceType, gvkFilter, dispatchers, notification, endpoint)
		if err != nil {
			return nil, fmt.Errorf("resolve %s: %w", reg.Extractor.TypedName(), err)
		}

		if matchedSrc == nil {
			if reg.DefaultSource == nil {
				msg := fmt.Sprintf("extractor %s requires source type %s, not configured",
					reg.Extractor.TypedName(), reg.SourceType)
				if reg.IfMissing == fwkdl.Warn {
					logger.Info("datalayer: skipping unresolved dependency", "reason", msg)
					continue
				}
				return nil, errors.New(msg)
			}
			if err := registerPlanSource(reg.DefaultSource, gvk, dispatchers, notification, endpoint); err != nil {
				return nil, fmt.Errorf("auto-register default source for %s: %w", reg.Extractor.TypedName(), err)
			}
			srcName = reg.DefaultSource.TypedName().Name
			matchedSrc = reg.DefaultSource
		}

		if err := r.validateSourceExtractors(matchedSrc, []fwkplugin.Plugin{reg.Extractor}); err != nil {
			return nil, fmt.Errorf("code-registered extractor %s incompatible with source %s: %w",
				reg.Extractor.TypedName(), srcName, err)
		}

		extType := reg.Extractor.TypedName().Type
		if _, alreadyBound := boundTypes[srcName][extType]; alreadyBound {
			continue
		}

		if _, ok := matchedSrc.(fwkdl.PollingDispatcher); ok {
			if err := stagePollingExtractor(matchedSrc, reg.Extractor); err != nil {
				return nil, fmt.Errorf("dispatcher %s rejected pending extractor %s: %w",
					matchedSrc.TypedName(), reg.Extractor.TypedName(), err)
			}
		} else {
			recordEventExtractor(matchedSrc, srcName, reg.Owner.Name, reg.Extractor)
		}
	}

	if mgr != nil && mgr.GetRESTMapper() != nil {
		if err := notification.ForEach(func(_ string, src fwkdl.NotificationSource) error {
			srcGVK := src.GVK()
			if boundGVKs[srcGVK] {
				return nil
			}
			if _, err := mgr.GetRESTMapper().RESTMapping(srcGVK.GroupKind(), srcGVK.Version); err != nil {
				return fmt.Errorf("notification source %s GVK %s cannot be mapped: %w", src.TypedName(), srcGVK, err)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}

	var crossReplicaPub *crossReplicaPublisher
	if cfg != nil {
		crossReplicaPub = newCrossReplicaPublisher(cfg.Syncer, extractors, cfg.SyncInterval, cfg.PublishTimeout)
	}

	logger.Info("Datalayer runtime configured",
		"pollers", dispatchers.Count(),
		"notifiers", notification.Count(),
		"endpointSources", endpoint.Count())

	return &CompiledPlan{
		pollingInterval:        pollingInterval,
		dispatchers:            dispatchers,
		notification:           notification,
		endpoint:               endpoint,
		extractors:             extractors,
		pollingExtractors:      pollingExtractors,
		preAppendedPollers:     preAppendedPollers,
		endpointExtractors:     endpointExtractors,
		notificationExtractors: notificationExtractors,
		extractorKeys:          extractorKeys,
		crossReplicaPub:        crossReplicaPub,
	}, nil
}

func (r *Runtime) isSyncerStartedLocked(st fwkdl.CrossReplicaStarter) bool {
	if st == nil || r.startedSyncers == nil || !reflect.TypeOf(st).Comparable() {
		return false
	}
	_, ok := r.startedSyncers[st]
	return ok
}

func (r *Runtime) markSyncerStartedLocked(st fwkdl.CrossReplicaStarter) {
	if st == nil || !reflect.TypeOf(st).Comparable() {
		return
	}
	if r.startedSyncers == nil {
		r.startedSyncers = make(map[fwkdl.CrossReplicaStarter]struct{})
	}
	r.startedSyncers[st] = struct{}{}
}

func (r *Runtime) unmarkSyncerStartedLocked(st fwkdl.CrossReplicaStarter) {
	if st == nil || r.startedSyncers == nil || !reflect.TypeOf(st).Comparable() {
		return
	}
	delete(r.startedSyncers, st)
}

func (r *Runtime) isPollerStartedLocked(s fwkdl.StartablePollingSource) bool {
	if s == nil || r.startedPollers == nil || !reflect.TypeOf(s).Comparable() {
		return false
	}
	_, ok := r.startedPollers[s]
	return ok
}

func (r *Runtime) markPollerStartedLocked(s fwkdl.StartablePollingSource) {
	if s == nil || !reflect.TypeOf(s).Comparable() {
		return
	}
	if r.startedPollers == nil {
		r.startedPollers = make(map[fwkdl.StartablePollingSource]struct{})
	}
	r.startedPollers[s] = struct{}{}
}

// WarmAndVerifyPlan starts any newly introduced background polling sources,
// cross-replica starters, and Kubernetes GVK notification controllers, waiting
// up to readinessTimeout for newly bound GVK caches to finish initial sync.
func (r *Runtime) WarmAndVerifyPlan(ctx context.Context, plan *CompiledPlan, readinessTimeout time.Duration) error {
	bgCtx := r.runtimeContext(ctx)

	for _, d := range plan.dispatchers.Dispatchers() {
		raw := unwrapPollingDispatcher(d)
		s, ok := raw.(fwkdl.StartablePollingSource)
		if !ok {
			continue
		}
		r.stateMu.RLock()
		already := r.isPollerStartedLocked(s)
		r.stateMu.RUnlock()
		if already {
			continue
		}
		if err := s.Start(bgCtx); err != nil {
			return fmt.Errorf("failed to start polling source %s: %w", d.TypedName(), err)
		}
		r.stateMu.Lock()
		r.markPollerStartedLocked(s)
		r.stateMu.Unlock()
	}

	r.stateMu.RLock()
	syncStarted := r.crossReplicaSyncStarted
	mgr := r.mgr
	r.stateMu.RUnlock()

	if syncStarted && plan.crossReplicaPub != nil {
		if starter, ok := plan.crossReplicaPub.syncer.(fwkdl.CrossReplicaStarter); ok {
			r.stateMu.RLock()
			already := r.isSyncerStartedLocked(starter)
			r.stateMu.RUnlock()
			if !already {
				if err := starter.Start(bgCtx); err != nil {
					return fmt.Errorf("failed to start cross-replica syncer: %w", err)
				}
				r.stateMu.Lock()
				r.markSyncerStartedLocked(starter)
				r.stateMu.Unlock()
				plan.newlyStartedSync = starter
			}
		}
	}

	if mgr == nil {
		return nil
	}

	var newSyncs []*notificationInitialSync
	err := plan.notification.ForEach(func(srcName string, src fwkdl.NotificationSource) error {
		srcGVK := src.GVK()
		r.stateMu.RLock()
		_, exists := r.boundNotifications[srcGVK]
		r.stateMu.RUnlock()
		if exists {
			return nil
		}

		extractors := extractNotificationExtractors(plan.extractors, srcName)
		reconciler, initialSync, bindErr := bindNotificationController(src, extractors, mgr, true)
		if bindErr != nil {
			return fmt.Errorf("failed to bind notification source %s: %w", src.TypedName(), bindErr)
		}
		r.stateMu.Lock()
		if r.boundNotifications == nil {
			r.boundNotifications = make(map[schema.GroupVersionKind]*boundNotificationController)
		}
		r.boundNotifications[srcGVK] = &boundNotificationController{
			reconciler:  reconciler,
			initialSync: initialSync,
		}
		r.stateMu.Unlock()
		plan.newlyBoundGVKs = append(plan.newlyBoundGVKs, srcGVK)
		newSyncs = append(newSyncs, initialSync)
		return nil
	})
	if err != nil {
		r.AbortPlan(plan)
		return err
	}

	if len(newSyncs) == 0 {
		return nil
	}

	checkAll := func() error {
		for _, s := range newSyncs {
			if !s.hasSynced() {
				return fmt.Errorf("notification source %s has not processed its initial events", s.tracker.Name())
			}
		}
		return nil
	}
	if err := checkAll(); err == nil {
		return nil
	}

	if readinessTimeout <= 0 {
		readinessTimeout = 10 * time.Second
	}
	waitCtx, cancel := context.WithTimeout(ctx, readinessTimeout)
	defer cancel()
	ticker := time.NewTicker(readinessPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-waitCtx.Done():
			if err := checkAll(); err != nil {
				r.AbortPlan(plan)
				return fmt.Errorf("datalayer readiness timed out after %s: %w", readinessTimeout, err)
			}
			return nil
		case <-ticker.C:
			if err := checkAll(); err == nil {
				return nil
			}
		}
	}
}

// AbortPlan detaches any newly bound GVK notification controllers and cleans up
// staged runtime bookkeeping when a candidate reload is rejected before commit.
func (r *Runtime) AbortPlan(plan *CompiledPlan) {
	if plan == nil {
		return
	}
	r.stateMu.Lock()
	defer r.stateMu.Unlock()

	if plan.newlyStartedSync != nil {
		r.unmarkSyncerStartedLocked(plan.newlyStartedSync)
	}
	for _, gvk := range plan.newlyBoundGVKs {
		if bound, ok := r.boundNotifications[gvk]; ok {
			bound.reconciler.setTarget(nil, nil)
		}
	}
}

// CommitPlan atomically applies plan onto Runtime, updating polling extractors,
// per-endpoint collectors, cross-replica publishers, GVK notification targets,
// and replaying cached notifications and live endpoints to newly added extractors.
func (r *Runtime) CommitPlan(ctx context.Context, plan *CompiledPlan, logger logr.Logger) error {
	if err := applyPlanPollingExtractors(plan); err != nil {
		return err
	}

	r.stateMu.RLock()
	mgr := r.mgr
	prevKeys := maps.Clone(r.activeExtractorKeys)
	r.stateMu.RUnlock()

	if mgr != nil && mgr.GetCache() != nil {
		r.replayPreExistingNotifications(ctx, mgr, plan, prevKeys, logger)
	}

	r.stateMu.Lock()
	defer r.stateMu.Unlock()

	r.endpointsMu.Lock()
	liveSnapshot := maps.Clone(r.liveEndpoints)
	r.endpointsMu.Unlock()

	planDisps := plan.dispatchers.Dispatchers()
	if len(planDisps) == 0 {
		for key := range liveSnapshot {
			if col, ok := r.collectors.Remove(key); ok {
				col.Stop()
			}
		}
	} else {
		intervalChanged := plan.pollingInterval != r.pollingInterval
		for key, le := range liveSnapshot {
			epDisps := cloneEndpointDispatchersSlice(planDisps)
			if existing, ok := r.collectors.Get(key); ok {
				var newTicker Ticker
				if intervalChanged {
					newTicker = NewTimeTicker(plan.pollingInterval)
				}
				_ = existing.Update(newTicker, epDisps)
			} else {
				col := NewCollector()
				if r.collectors.Register(key, col) {
					epCtx := le.ctx
					if epCtx == nil {
						epCtx = r.runtimeContext(ctx)
					}
					if err := col.Start(epCtx, NewTimeTicker(plan.pollingInterval), le.endpoint, epDisps); err != nil {
						logger.Error(err, "failed to start collector during reconfigure", "endpoint", key)
						r.collectors.Remove(key)
					}
				}
			}
		}
	}

	prevPub := r.crossReplicaPub
	newPub := plan.crossReplicaPub
	pubChanged := true
	if prevPub == nil && newPub == nil {
		pubChanged = false
	} else if prevPub != nil && newPub != nil &&
		prevPub.syncer == newPub.syncer &&
		prevPub.interval == newPub.interval &&
		prevPub.publishTimeout == newPub.publishTimeout &&
		sameContributors(prevPub.contributors, newPub.contributors) {
		newPub = prevPub
		pubChanged = false
	}

	if pubChanged {
		if prevPub != nil {
			prevPub.stop()
			if newPub != nil && newPub.syncer == prevPub.syncer && len(liveSnapshot) > 0 {
				cleanupDroppedContributorState(r.runtimeContext(ctx), prevPub, newPub, liveSnapshot)
			}
		}
		if newPub != nil {
			keys := slices.Collect(maps.Keys(liveSnapshot))
			newPub.seedEndpoints(keys)
			if r.crossReplicaSyncStarted {
				bgCtx := r.runtimeContext(ctx)
				if starter, ok := newPub.syncer.(fwkdl.CrossReplicaStarter); ok {
					if !r.isSyncerStartedLocked(starter) {
						if err := starter.Start(bgCtx); err != nil {
							logger.Error(err, "failed to start cross-replica syncer during commit")
						} else {
							r.markSyncerStartedLocked(starter)
						}
					}
				}
				newPub.start(bgCtx)
			}
		}
	}

	r.logger = logger
	r.pollingInterval = plan.pollingInterval
	r.dispatchers = plan.dispatchers
	r.notification = plan.notification
	r.endpoint = plan.endpoint
	r.extractors = plan.extractors
	r.crossReplicaPub = newPub
	r.activeExtractorKeys = plan.extractorKeys

	if len(liveSnapshot) > 0 && !plan.endpoint.IsEmpty() {
		plan.endpoint.Range(func(srcName string, src fwkdl.EndpointSource) bool {
			entries := plan.endpointExtractors[srcName]
			if len(entries) == 0 {
				return true
			}
			for _, le := range liveSnapshot {
				epCtx := le.ctx
				if epCtx == nil {
					epCtx = r.runtimeContext(ctx)
				}
				processed, err := src.NotifyEndpoint(epCtx, fwkdl.EndpointEvent{
					Type:     fwkdl.EventAddOrUpdate,
					Endpoint: le.endpoint,
				})
				if err != nil {
					logger.Error(err, "endpoint source failed during reconfigure replay", "source", srcName)
					continue
				}
				if processed == nil {
					continue
				}
				for _, entry := range entries {
					epExt, ok := entry.plugin.(fwkdl.EndpointExtractor)
					if !ok {
						continue
					}
					_, wasActive := prevKeys[entry.lineageKey]
					switch {
					case !wasActive:
						if err := runRecoveredExtractor(logger, src.TypedName().Type, entry.plugin.TypedName().Type, func() error {
							return epExt.Extract(epCtx, *processed)
						}); err != nil {
							metrics.RecordDataLayerExtractError(src.TypedName().Type, entry.plugin.TypedName().Type)
							logger.Error(err, "endpoint extractor failed during reconfigure replay", "extractor", entry.plugin.TypedName())
						}
						if newPub != nil {
							newPub.handleEndpointEvent(epCtx, *processed, entry.plugin)
						}
					case pubChanged:
						if newPub != nil && contributorPublishedBy(newPub, entry.plugin) {
							newPub.handleEndpointEvent(epCtx, *processed, entry.plugin)
						} else if prevPub != nil && contributorPublishedBy(prevPub, entry.plugin) {
							if err := runRecoveredExtractor(logger, src.TypedName().Type, entry.plugin.TypedName().Type, func() error {
								return epExt.Extract(epCtx, *processed)
							}); err != nil {
								metrics.RecordDataLayerExtractError(src.TypedName().Type, entry.plugin.TypedName().Type)
								logger.Error(err, "endpoint extractor failed restoring local attribute", "extractor", entry.plugin.TypedName())
							}
						}
					}
				}
			}
			return true
		})
	}

	plannedByGVK := make(map[schema.GroupVersionKind]struct {
		src        fwkdl.NotificationSource
		extractors []fwkdl.NotificationExtractor
	})
	plan.notification.Range(func(srcName string, src fwkdl.NotificationSource) bool {
		plannedByGVK[src.GVK()] = struct {
			src        fwkdl.NotificationSource
			extractors []fwkdl.NotificationExtractor
		}{
			src:        src,
			extractors: extractNotificationExtractors(plan.extractors, srcName),
		}
		return true
	})

	activeSyncs := make([]*notificationInitialSync, 0, len(plannedByGVK))
	for gvk, bound := range r.boundNotifications {
		if target, ok := plannedByGVK[gvk]; ok {
			bound.reconciler.setTarget(target.src, target.extractors)
			activeSyncs = append(activeSyncs, bound.initialSync)
		} else {
			bound.reconciler.setTarget(nil, nil)
		}
	}

	r.notificationSyncMu.Lock()
	if r.notificationSyncs != nil {
		r.notificationSyncs = activeSyncs
	}
	r.notificationSyncMu.Unlock()

	return nil
}

func (r *Runtime) replayPreExistingNotifications(
	ctx context.Context,
	mgr ctrl.Manager,
	plan *CompiledPlan,
	prevKeys map[string]struct{},
	logger logr.Logger,
) {
	newlyBound := make(map[schema.GroupVersionKind]bool, len(plan.newlyBoundGVKs))
	for _, gvk := range plan.newlyBoundGVKs {
		newlyBound[gvk] = true
	}

	plan.notification.Range(func(srcName string, src fwkdl.NotificationSource) bool {
		srcGVK := src.GVK()
		if newlyBound[srcGVK] {
			return true
		}
		r.stateMu.RLock()
		_, existed := r.boundNotifications[srcGVK]
		r.stateMu.RUnlock()
		if !existed {
			return true
		}

		var newExts []fwkdl.NotificationExtractor
		for _, entry := range plan.notificationExtractors[srcName] {
			if _, wasActive := prevKeys[entry.lineageKey]; !wasActive {
				if ne, ok := entry.plugin.(fwkdl.NotificationExtractor); ok {
					newExts = append(newExts, ne)
				}
			}
		}
		if len(newExts) == 0 {
			return true
		}

		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   srcGVK.Group,
			Version: srcGVK.Version,
			Kind:    srcGVK.Kind + "List",
		})
		if err := mgr.GetCache().List(ctx, list); err != nil {
			logger.Error(err, "failed to list cached objects during notification replay", "gvk", srcGVK)
			return true
		}
		for i := range list.Items {
			obj := list.Items[i].DeepCopy()
			obj.SetGroupVersionKind(srcGVK)
			ev := fwkdl.NotificationEvent{
				Type:   fwkdl.EventAddOrUpdate,
				Object: obj,
			}
			processed, err := src.Notify(ctx, ev)
			if err != nil || processed == nil {
				continue
			}
			for _, ext := range newExts {
				if err := runRecoveredExtractor(logger, src.TypedName().Type, ext.TypedName().Type, func() error {
					return ext.Extract(ctx, *processed)
				}); err != nil {
					metrics.RecordDataLayerExtractError(src.TypedName().Type, ext.TypedName().Type)
					logger.Error(err, "notification extractor failed during cache replay", "extractor", ext.TypedName())
				}
			}
		}
		return true
	})
}

func (r *Runtime) runtimeContext(fallback context.Context) context.Context {
	if r.servingCtx != nil {
		return r.servingCtx
	}
	if fallback != nil {
		return fallback
	}
	return context.Background()
}

func applyPlanPollingExtractors(plan *CompiledPlan) error {
	for srcName, disp := range plan.dispatchers.Dispatchers() {
		raw := unwrapPollingDispatcher(disp)
		exts := plan.pollingExtractors[srcName]
		if reconf, ok := raw.(fwkdl.ReconfigurablePollingDispatcher); ok {
			if err := reconf.SetExtractors(exts); err != nil {
				return fmt.Errorf("dispatcher %s rejected extractor set: %w", disp.TypedName(), err)
			}
		} else if !plan.preAppendedPollers[srcName] {
			for _, ext := range exts {
				if err := raw.AppendExtractor(ext); err != nil {
					return fmt.Errorf("dispatcher %s rejected extractor %s: %w",
						disp.TypedName(), ext.TypedName(), err)
				}
			}
		}
	}
	return nil
}

func unwrapPollingDispatcher(d fwkdl.PollingDispatcher) fwkdl.PollingDispatcher {
	if id, ok := d.(*intervalDispatcher); ok {
		return id.PollingDispatcher
	}
	return d
}

func cloneEndpointDispatchersMap(p *pollingDispatchers) []fwkdl.PollingDispatcher {
	return cloneEndpointDispatchersSlice(p.Dispatchers())
}

func cloneEndpointDispatchersSlice(disps map[string]fwkdl.PollingDispatcher) []fwkdl.PollingDispatcher {
	out := make([]fwkdl.PollingDispatcher, 0, len(disps))
	for _, d := range disps {
		if id, ok := d.(*intervalDispatcher); ok {
			d = newIntervalDispatcher(id.PollingDispatcher, id.period)
		}
		out = append(out, d)
	}
	return out
}

func buildExtractorLineageKey(
	variant sourceVariant,
	srcKey string,
	ownerName string,
	ext fwkplugin.Plugin,
	ownerToken OwnerTokenFunc,
) string {
	tok := ""
	if ownerToken != nil && ownerName != "" {
		tok = ownerToken(ownerName)
	}
	if tok == "" {
		rv := reflect.ValueOf(ext)
		if rv.Kind() == reflect.Pointer {
			tok = fmt.Sprintf("%s@%x", ext.TypedName().String(), rv.Pointer())
		} else {
			tok = ext.TypedName().String()
		}
	}
	return fmt.Sprintf("%s|%s|%s|%s", variant, srcKey, ext.TypedName().String(), tok)
}

func extractNotificationExtractors(extractors *extractorMap, srcName string) []fwkdl.NotificationExtractor {
	rawExts, ok := extractors.Get(srcName)
	if !ok {
		return nil
	}
	out := make([]fwkdl.NotificationExtractor, len(rawExts))
	for i, e := range rawExts {
		out[i] = e.(fwkdl.NotificationExtractor)
	}
	return out
}

func sameContributors(a, b []fwkdl.CrossReplicaContributor) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func contributorPublishedBy(pub *crossReplicaPublisher, ext fwkplugin.Plugin) bool {
	if pub == nil {
		return false
	}
	c, ok := ext.(fwkdl.CrossReplicaContributor)
	if !ok || c.CrossReplicaState().SyncDisabled {
		return false
	}
	stateKey := c.CrossReplicaState().StateKey
	for _, member := range pub.contributors {
		if member.CrossReplicaState().StateKey == stateKey {
			return true
		}
	}
	return false
}

func cleanupDroppedContributorState(
	ctx context.Context,
	prevPub, newPub *crossReplicaPublisher,
	liveSnapshot map[types.NamespacedName]liveEndpoint,
) {
	kept := make(map[fwkdl.StateKey]bool, len(newPub.contributors))
	for _, c := range newPub.contributors {
		kept[c.CrossReplicaState().StateKey] = true
	}
	var dropped []fwkdl.StateKey
	for _, c := range prevPub.contributors {
		sk := c.CrossReplicaState().StateKey
		if !kept[sk] {
			dropped = append(dropped, sk)
		}
	}
	if len(dropped) == 0 {
		return
	}
	delCtx, cancel := context.WithTimeout(ctx, prevPub.publishTimeout)
	defer cancel()
	for key := range liveSnapshot {
		endpointID := key.String()
		for _, sk := range dropped {
			_ = prevPub.syncer.Delete(delCtx, sk, endpointID)
		}
	}
}

func registerPlanSource(
	src fwkplugin.Plugin,
	g *gvk,
	dispatchers *pollingDispatchers,
	notification *notificationManager,
	endpoint *endpointManager,
) error {
	var variants []string
	if _, ok := src.(fwkdl.PollingDispatcher); ok {
		variants = append(variants, string(variantPolling))
	}
	if _, ok := src.(fwkdl.NotificationSource); ok {
		variants = append(variants, string(variantNotification))
	}
	if _, ok := src.(fwkdl.EndpointSource); ok {
		variants = append(variants, string(variantEndpoint))
	}
	if len(variants) > 1 {
		return fmt.Errorf("source %s implements multiple variant interfaces (%v); a source must implement exactly one of PollingDispatcher, NotificationSource, EndpointSource",
			src.TypedName().String(), variants)
	}

	switch s := src.(type) {
	case fwkdl.PollingDispatcher:
		return dispatchers.Register(s)
	case fwkdl.NotificationSource:
		if err := g.Check(s); err != nil {
			return err
		}
		notification.Set(s)
		return nil
	case fwkdl.EndpointSource:
		endpoint.Set(s)
		return nil
	default:
		return fmt.Errorf("skipping unknown datasource plugin type %s", src.TypedName().String())
	}
}

func validatePlanNoCrossVariantCollisions(
	dispatchers *pollingDispatchers,
	notification *notificationManager,
	endpoint *endpointManager,
) error {
	type seenSource struct {
		variant sourceVariant
		name    string
	}
	seen := make(map[string]seenSource)

	check := func(name string, src fwkplugin.Plugin, v sourceVariant) error {
		t := src.TypedName().Type
		if prior, ok := seen[t]; ok && prior.variant != v {
			return fmt.Errorf("%w: %q in %s (%s) and %s (%s)",
				ErrSourceTypeCollision, t, prior.variant, prior.name, v, name)
		}
		seen[t] = seenSource{variant: v, name: name}
		return nil
	}

	for name, disp := range dispatchers.Dispatchers() {
		if err := check(name, disp, variantPolling); err != nil {
			return err
		}
	}

	var firstErr error
	notification.Range(func(name string, src fwkdl.NotificationSource) bool {
		if err := check(name, src, variantNotification); err != nil {
			firstErr = err
			return false
		}
		return true
	})
	if firstErr != nil {
		return firstErr
	}
	endpoint.Range(func(name string, src fwkdl.EndpointSource) bool {
		if err := check(name, src, variantEndpoint); err != nil {
			firstErr = err
			return false
		}
		return true
	})
	return firstErr
}

func findPlanSourceByType(
	sourceType string,
	gvkFilter *schema.GroupVersionKind,
	dispatchers *pollingDispatchers,
	notification *notificationManager,
	endpoint *endpointManager,
) (string, fwkplugin.Plugin, error) {
	matches := func(src fwkplugin.Plugin) bool {
		if src.TypedName().Type != sourceType {
			return false
		}
		if gvkFilter != nil {
			if ns, ok := src.(fwkdl.NotificationSource); ok {
				if ns.GVK().String() != gvkFilter.String() {
					return false
				}
			}
		}
		return true
	}

	var pollingHit sourceHit
	for name, disp := range dispatchers.Dispatchers() {
		if matches(disp) {
			pollingHit = sourceHit{variant: variantPolling, name: name, src: disp}
			break
		}
	}

	matched, err := findUnique(sourceType,
		pollingHit,
		notification.findFirst(matches),
		endpoint.findFirst(matches),
	)
	if err != nil {
		return "", nil, err
	}
	return matched.name, matched.src, nil
}
