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

package handlers

import (
	"sync"

	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
)

// StreamSnapshot holds the immutable request-processing components pinned for
// the full lifecycle of a single ext_proc stream.
type StreamSnapshot struct {
	Director       Director
	ParserRegistry *ParserRegistry
	EvictionLookup EvictChannelLookup
	Responders     []fwkrh.Responder

	onRelease   func()
	releaseOnce sync.Once
}

// NewStreamSnapshot constructs a StreamSnapshot with an optional release callback
// invoked at most once when the stream finishes.
func NewStreamSnapshot(
	director Director,
	parserRegistry *ParserRegistry,
	evictionLookup EvictChannelLookup,
	responders []fwkrh.Responder,
	onRelease func(),
) *StreamSnapshot {
	return &StreamSnapshot{
		Director:       director,
		ParserRegistry: parserRegistry,
		EvictionLookup: evictionLookup,
		Responders:     responders,
		onRelease:      onRelease,
	}
}

// Release releases the stream's reference to this snapshot at most once.
func (s *StreamSnapshot) Release() {
	if s == nil {
		return
	}
	s.releaseOnce.Do(func() {
		if s.onRelease != nil {
			s.onRelease()
		}
	})
}

// SnapshotProvider acquires the active StreamSnapshot at the start of an ext_proc stream.
type SnapshotProvider interface {
	AcquireStreamSnapshot() *StreamSnapshot
}
