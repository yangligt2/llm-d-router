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

package disaggregatedsetrollout

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	sourcenotifications "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/notifications"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/util/sessionaffinity"
	podutil "github.com/llm-d/llm-d-router/pkg/epp/util/pod"
)

const (
	// PluginType is the plugin type for revision gating, strict revision
	// filtering, and revision response-header stamping.
	PluginType       = "disaggregatedset-rollout-screener"
	podExtractorType = "disaggregatedset-rollout-pod-extractor"
)

var podGVK = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}

type rolloutCore struct {
	typedName              fwkplugin.TypedName
	scope                  labels.Selector
	revisionLabelKey       string
	roleLabelKey           string
	active                 bool
	localRevisionDecisions *fwkplugin.PluginState
	selections             *selectionFractions

	mu                  sync.RWMutex
	pods                map[types.NamespacedName]podInfo
	distribution        revisionDistribution
	mode                GatingMode
	requiredRoles       []string
	coordinationEnabled bool
}

// Screener gates revisions before scheduling. ResponseHeader stamps the
// selected endpoint's revision.
type Screener struct {
	*rolloutCore
	config                   Config
	revisionHeaderName       string
	revisionDecisionStateKey fwkdl.StateKey
	handle                   fwkplugin.Handle
	overflowGuard            fwksched.Filter

	// prefixCache and prefixMatchDataKey are set only when
	// affinity.prefixCache is configured.
	prefixCache        *RevisionPrefixCache
	prefixMatchDataKey fwkplugin.DataKey
}

type podInfo struct {
	revision string
	role     string
	ready    bool
}

type revisionDistribution struct {
	roleCounts        map[string]map[string]int
	shares            map[string]float64
	needsCoordination bool
}

var (
	_ fwkplugin.Plugin              = (*Screener)(nil)
	_ fwkplugin.ConsumerPlugin      = (*Screener)(nil)
	_ fwkplugin.Reloadable          = (*Screener)(nil)
	_ fwkrh.Screener                = (*Screener)(nil)
	_ fwkrh.ResponseHeaderProcessor = (*Screener)(nil)
	_ fwkdl.Registrant              = (*Screener)(nil)
	_ fwkdl.NotificationExtractor   = (*podNotificationHandler)(nil)
)

// ConfigParser decodes the parameters for the config loader, which reads the
// overflow guard's pluginRef to create the guard before the Screener.
func ConfigParser(parameters *json.Decoder, _ fwkplugin.Handle) (any, error) {
	config := &Config{}
	if parameters == nil {
		return config, nil
	}
	if err := parameters.Decode(config); err != nil {
		return nil, fmt.Errorf("decode disaggregatedset-rollout-screener parameters: %w", err)
	}
	return config, nil
}

// Factory creates a disaggregatedset-rollout-screener from normal plugin parameters.
func Factory(name string, parameters *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
	if name == "" {
		name = PluginType
	}
	if parameters == nil {
		return nil, errors.New("disaggregatedset-rollout-screener requires parameters")
	}
	parsed, err := ConfigParser(parameters, handle)
	if err != nil {
		return nil, err
	}
	config := *parsed.(*Config)
	if err := config.Validate(); err != nil {
		return nil, err
	}
	scope, err := labels.Parse(config.Scope.LabelSelector)
	if err != nil {
		return nil, fmt.Errorf("parse scope.labelSelector: %w", err)
	}
	registerMetrics()
	screener := newScreener(name, config, scope, handle)
	if err := screener.resolveOverflowGuard(); err != nil {
		return nil, err
	}
	return screener, nil
}

func newScreener(name string, config Config, scope labels.Selector, handle fwkplugin.Handle) *Screener {
	revisionHeaderName := ""
	revisionLabelKey := ""
	roleLabelKey := ""
	if config.RevisionGating != nil {
		revisionHeaderName = config.RevisionGating.RevisionHeaderName
		revisionLabelKey = config.RevisionGating.RevisionLabelKey
		roleLabelKey = config.RevisionGating.RoleLabelKey
	}
	active := config.RevisionGating.Active()
	var mode GatingMode
	var requiredRoles []string
	if active {
		mode = config.RevisionGating.Mode
		requiredRoles = slices.Clone(config.RevisionGating.RequiredRoles)
	}
	ctx := context.Background()
	if handle != nil && handle.Context() != nil {
		ctx = handle.Context()
	}
	core := &rolloutCore{
		typedName:              fwkplugin.TypedName{Type: PluginType, Name: name},
		scope:                  scope,
		revisionLabelKey:       revisionLabelKey,
		roleLabelKey:           roleLabelKey,
		active:                 active,
		localRevisionDecisions: fwkplugin.NewPluginState(ctx),
		selections:             newSelectionFractions(),
		pods:                   make(map[types.NamespacedName]podInfo),
		mode:                   mode,
		requiredRoles:          requiredRoles,
		coordinationEnabled:    config.RevisionGating.coordinationEnabled(),
	}
	return newOuterScreener(core, config, revisionHeaderName, handle)
}

func newOuterScreener(core *rolloutCore, config Config, revisionHeaderName string, handle fwkplugin.Handle) *Screener {
	screener := &Screener{
		rolloutCore:              core,
		config:                   config,
		revisionHeaderName:       revisionHeaderName,
		revisionDecisionStateKey: fwkdl.StateKey("disaggregatedset-rollout:" + core.typedName.Name),
		handle:                   handle,
	}
	if config.RevisionGating.affinityMode() == AffinityModePrefix && config.RevisionGating.Affinity.PrefixCache != nil {
		screener.prefixCache = config.RevisionGating.Affinity.PrefixCache
		screener.prefixMatchDataKey = attrprefix.PrefixCacheMatchInfoDataKey.WithNonEmptyProducerName(screener.prefixCache.ProducerName)
	}
	return screener
}

// Reload validates updated rollout parameters, resolves any overflow guard
// against handle, and preserves the warmed Pod revision state when the Pod
// selector, label keys, and active gating state are unchanged.
func (c *Screener) Reload(parameters *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, fwkplugin.CommitFunc, error) {
	if parameters == nil {
		return nil, nil, errors.New("disaggregatedset-rollout-screener requires parameters")
	}
	parsed, err := ConfigParser(parameters, handle)
	if err != nil {
		return nil, nil, err
	}
	config := *parsed.(*Config)
	if err := config.Validate(); err != nil {
		return nil, nil, err
	}
	revisionHeaderName := ""
	revisionLabelKey := ""
	roleLabelKey := ""
	if config.RevisionGating != nil {
		revisionHeaderName = config.RevisionGating.RevisionHeaderName
		revisionLabelKey = config.RevisionGating.RevisionLabelKey
		roleLabelKey = config.RevisionGating.RoleLabelKey
	}
	active := config.RevisionGating.Active()
	if config.Scope.LabelSelector != c.config.Scope.LabelSelector ||
		revisionLabelKey != c.revisionLabelKey ||
		roleLabelKey != c.roleLabelKey ||
		active != c.active {
		return nil, nil, fwkplugin.ErrReloadFallbackToFactory
	}

	core := c.rolloutCore
	next := newOuterScreener(core, config, revisionHeaderName, handle)
	if err := next.resolveOverflowGuard(); err != nil {
		return nil, nil, err
	}

	var newMode GatingMode
	var newRequiredRoles []string
	if active {
		newMode = config.RevisionGating.Mode
		newRequiredRoles = slices.Clone(config.RevisionGating.RequiredRoles)
	}
	newCoordinationEnabled := config.RevisionGating.coordinationEnabled()
	return next, func() {
		core.mu.Lock()
		defer core.mu.Unlock()
		if core.mode != newMode {
			for revision := range core.distribution.roleCounts {
				revisionGatingShare.DeleteLabelValues(PluginType, core.typedName.Name, string(core.mode), revision)
			}
		}
		core.mode = newMode
		core.requiredRoles = newRequiredRoles
		core.coordinationEnabled = newCoordinationEnabled
		core.rebuildDistributionLocked()
	}, nil
}

func (c *Screener) TypedName() fwkplugin.TypedName { return c.typedName }

// Consumes declares the request attributes named by affinity sources when
// prefix affinity is enabled, requires PrefixCacheMatchInfo when
// affinity.prefixCache is set, so the prefix cache producer and the tokenizer
// it needs run during request handling, before this Screener, and declares
// what the overflow guard consumes.
func (c *Screener) Consumes() fwkplugin.DataDependencies {
	deps := fwkplugin.DataDependencies{}
	if c.config.RevisionGating.affinityMode() == AffinityModePrefix {
		deps = sessionaffinity.SourcesConsumes(c.config.RevisionGating.Affinity.Sources)
		if c.prefixCache != nil {
			deps.Required = map[fwkplugin.DataKey]any{c.prefixMatchDataKey: attrprefix.PrefixCacheMatchInfo{}}
		}
	}
	// The overflow guard runs inside Screen, on the endpoints scoped to this
	// declaration, so it reads through what the Screener declares.
	if guard, ok := c.overflowGuard.(fwkplugin.ConsumerPlugin); ok {
		guardDeps := guard.Consumes()
		for key, witness := range guardDeps.Required {
			if deps.Required == nil {
				deps.Required = map[fwkplugin.DataKey]any{}
			}
			deps.Required[key] = witness
			delete(deps.Optional, key)
		}
		for key, witness := range guardDeps.Optional {
			if _, required := deps.Required[key]; required {
				continue
			}
			if deps.Optional == nil {
				deps.Optional = map[fwkplugin.DataKey]any{}
			}
			deps.Optional[key] = witness
		}
	}
	return deps
}

// RegisterDependencies requests the framework-owned core/v1 Pod notification
// source. No controller-runtime Manager or Kubernetes client enters the plugin.
func (c *Screener) RegisterDependencies(registrar fwkdl.Registrar) error {
	if !c.active {
		return nil
	}
	handler := &podNotificationHandler{core: c.rolloutCore}
	return registrar.Register(fwkdl.PendingRegistration{
		Owner:      c.typedName,
		SourceType: sourcenotifications.NotificationSourceType,
		Extractor:  handler,
		DefaultSource: sourcenotifications.NewK8sNotificationSource(
			sourcenotifications.NotificationSourceType,
			c.typedName.Name+"/pod",
			podGVK,
		),
	})
}

// ResponseHeader stamps the selected revision after the upstream endpoint
// begins responding.
func (c *Screener) ResponseHeader(_ context.Context, _ *fwksched.InferenceRequest, response *fwkrh.Response, endpoint *fwkdl.EndpointMetadata) {
	if endpoint == nil || response == nil || response.Headers == nil {
		return
	}
	if revision := endpoint.Labels[c.revisionLabelKey]; revision != "" {
		response.Headers[c.revisionHeaderName] = revision
	}
}

type podNotificationHandler struct {
	core *rolloutCore
}

func (h *podNotificationHandler) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: podExtractorType, Name: h.core.typedName.Name + "/pod"}
}

func (h *podNotificationHandler) GVK() schema.GroupVersionKind { return podGVK }

func (h *podNotificationHandler) Extract(_ context.Context, event fwkdl.NotificationEvent) error {
	if event.Object == nil {
		return nil
	}
	key := types.NamespacedName{Name: event.Object.GetName(), Namespace: event.Object.GetNamespace()}
	if event.Type == fwkdl.EventDelete {
		h.core.removePod(key)
		return nil
	}

	pod := &corev1.Pod{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(event.Object.Object, pod); err != nil {
		return fmt.Errorf("convert Pod notification %s: %w", key, err)
	}
	if !h.core.tracksPod(pod) {
		h.core.removePod(key)
		return nil
	}

	h.core.mu.Lock()
	h.core.pods[key] = podInfo{
		revision: pod.Labels[h.core.revisionLabelKey],
		role:     pod.Labels[h.core.roleLabelKey],
		ready:    podutil.IsPodReady(pod),
	}
	h.core.rebuildDistributionLocked()
	h.core.mu.Unlock()
	return nil
}

func (c *rolloutCore) tracksPod(pod *corev1.Pod) bool {
	if pod == nil || !c.active {
		return false
	}
	if !c.scope.Matches(labels.Set(pod.Labels)) {
		return false
	}
	return pod.Labels[c.revisionLabelKey] != "" && pod.Labels[c.roleLabelKey] != ""
}

func (c *rolloutCore) removePod(key types.NamespacedName) {
	c.mu.Lock()
	delete(c.pods, key)
	c.rebuildDistributionLocked()
	c.mu.Unlock()
}

func (c *rolloutCore) rebuildDistributionLocked() {
	var requiredRoles []string
	var mode GatingMode
	if c.active {
		requiredRoles = c.requiredRoles
		mode = c.mode
	}
	roleCounts := make(map[string]map[string]int)
	observedRevisions := make(map[string]struct{})
	for _, pod := range c.pods {
		// NotReady Pods announce a rollout before the new revision can receive traffic.
		observedRevisions[pod.revision] = struct{}{}
		if !pod.ready {
			continue
		}
		incrementRoleCount(roleCounts, pod)
	}
	previous := c.distribution
	next := newRevisionDistribution(roleCounts, requiredRoles, mode)
	next.needsCoordination = c.coordinationEnabled && len(observedRevisions) > 1
	c.distribution = next
	recordRevisionGatingShares(c.typedName.Name, mode, previous, c.distribution)
}

func incrementRoleCount(counts map[string]map[string]int, pod podInfo) {
	if counts[pod.revision] == nil {
		counts[pod.revision] = make(map[string]int)
	}
	counts[pod.revision][pod.role]++
}

func newRevisionDistribution(roleCounts map[string]map[string]int, requiredRoles []string, mode GatingMode) revisionDistribution {
	covered := make(map[string]map[string]int, len(roleCounts))
	for revision, perRole := range roleCounts {
		if _, ok := revisionSumWeight(perRole, requiredRoles); ok {
			covered[revision] = perRole
		}
	}

	weights := make(map[string]int, len(roleCounts))
	if mode == GatingModeMaxRole {
		role := dominantRole(covered, requiredRoles)
		for revision, perRole := range covered {
			weights[revision] = perRole[role]
		}
	} else {
		for revision, perRole := range covered {
			weight, _ := revisionSumWeight(perRole, requiredRoles)
			weights[revision] = weight
		}
	}

	total := 0
	for _, weight := range weights {
		total += weight
	}

	shares := make(map[string]float64, len(weights))
	if total > 0 {
		for revision, weight := range weights {
			shares[revision] = float64(weight) / float64(total)
		}
	}
	return revisionDistribution{roleCounts: roleCounts, shares: shares}
}

func dominantRole(covered map[string]map[string]int, requiredRoles []string) string {
	dominant := ""
	dominantCount := -1
	for _, role := range requiredRoles {
		total := 0
		for _, perRole := range covered {
			total += perRole[role]
		}
		// RequiredRoles order resolves ties deterministically.
		if total > dominantCount {
			dominant = role
			dominantCount = total
		}
	}
	return dominant
}

func (c *rolloutCore) distributionSnapshot() revisionDistribution {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.distribution
}
