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

package registry

import (
	"sync"

	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts"
)

// DynamicPriorityBandControlPlane caches desired objective priorities and forwards
// them to whichever FlowRegistry is currently active. When flow control is enabled
// online after startup, cached priorities are applied synchronously on attachment.
type DynamicPriorityBandControlPlane struct {
	mu      sync.Mutex
	desired map[int]struct{}
	backend contracts.FlowRegistry
}

var _ contracts.PriorityBandControlPlane = &DynamicPriorityBandControlPlane{}

// NewDynamicPriorityBandControlPlane creates a control plane proxy with no initial backend.
func NewDynamicPriorityBandControlPlane() *DynamicPriorityBandControlPlane {
	return &DynamicPriorityBandControlPlane{
		desired: make(map[int]struct{}),
	}
}

// SubmitDesiredPriorities records the latest desired priorities and forwards them
// asynchronously to the active FlowRegistry when present.
func (p *DynamicPriorityBandControlPlane) SubmitDesiredPriorities(desired map[int]struct{}) {
	copied := clonePrioritySet(desired)
	p.mu.Lock()
	p.desired = copied
	backend := p.backend
	p.mu.Unlock()
	if backend != nil {
		backend.SubmitDesiredPriorities(copied)
	}
}

// ApplyInitialPriorities records desired priorities at startup and applies them
// synchronously to the active FlowRegistry so bands exist before traffic arrives.
func (p *DynamicPriorityBandControlPlane) ApplyInitialPriorities(desired map[int]struct{}) {
	copied := clonePrioritySet(desired)
	p.mu.Lock()
	p.desired = copied
	backend := p.backend
	p.mu.Unlock()
	if backend != nil && len(copied) > 0 {
		backend.ApplyDesiredPriorities(copied)
	}
}

// SetBackend attaches or detaches the active FlowRegistry. When a non-nil registry
// is attached, cached desired priorities are applied synchronously.
func (p *DynamicPriorityBandControlPlane) SetBackend(backend contracts.FlowRegistry) {
	p.mu.Lock()
	p.backend = backend
	copied := clonePrioritySet(p.desired)
	p.mu.Unlock()
	if backend != nil && len(copied) > 0 {
		backend.ApplyDesiredPriorities(copied)
	}
}

// DetachBackend clears the active FlowRegistry only when it still matches target.
func (p *DynamicPriorityBandControlPlane) DetachBackend(target contracts.FlowRegistry) {
	p.mu.Lock()
	if p.backend == target {
		p.backend = nil
	}
	p.mu.Unlock()
}

func clonePrioritySet(src map[int]struct{}) map[int]struct{} {
	copied := make(map[int]struct{}, len(src))
	for prio := range src {
		copied[prio] = struct{}{}
	}
	return copied
}
