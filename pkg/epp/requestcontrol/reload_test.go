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

package requestcontrol

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/epp/datastore"
	fcmocks "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts/mocks"
	fctypes "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/types"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/handlers"
)

type recordingReservationTracker struct {
	mu       sync.Mutex
	released []string
}

func (t *recordingReservationTracker) ReserveDispatch(string) bool { return true }

func (t *recordingReservationTracker) ReleaseDispatch(requestID string) bool {
	t.mu.Lock()
	t.released = append(t.released, requestID)
	t.mu.Unlock()
	return true
}

func (t *recordingReservationTracker) releasedIDs() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, len(t.released))
	copy(out, t.released)
	return out
}

type reservationSwappingFlowController struct {
	dispatchedTracker flowcontrol.DispatchReservationTracker
	fallbackTracker   *recordingReservationTracker
	onDispatched      func()
}

func (fc *reservationSwappingFlowController) EnqueueAndWait(
	ctx context.Context,
	req flowcontrol.FlowControlRequest,
) (fctypes.QueueOutcome, error) {
	out, _, err := fc.EnqueueAndWaitWithReservation(ctx, req)
	return out, err
}

func (fc *reservationSwappingFlowController) EnqueueAndWaitWithReservation(
	_ context.Context,
	_ flowcontrol.FlowControlRequest,
) (fctypes.QueueOutcome, flowcontrol.DispatchReservationTracker, error) {
	if fc.onDispatched != nil {
		fc.onDispatched()
	}
	return fctypes.QueueOutcomeDispatched, fc.dispatchedTracker, nil
}

func (fc *reservationSwappingFlowController) ReleaseDispatchReservation(requestID string) {
	if fc.fallbackTracker != nil {
		fc.fallbackTracker.ReleaseDispatch(requestID)
	}
}

type fixedScheduler struct {
	ep fwksched.Endpoint
}

func (s *fixedScheduler) Schedule(_ context.Context, _ *fwksched.InferenceRequest, _ []fwksched.Endpoint) (*fwksched.SchedulingResult, error) {
	return &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults: map[string]*fwksched.ProfileRunResult{
			"default": {TargetEndpoints: []fwksched.Endpoint{s.ep}},
		},
	}, nil
}

func TestDirector_ReleasesPinnedReservationTrackerAfterDetectorSwap(t *testing.T) {
	t.Parallel()

	epMeta := &fwkdl.EndpointMetadata{
		ID:      types.NamespacedName{Namespace: "default", Name: "pod-1"},
		Address: "10.0.0.1",
		Port:    "8000",
	}
	dlEp := fwkdl.NewEndpoint(epMeta, nil)
	schedEp := fwksched.NewEndpoint(epMeta, nil, nil)

	t.Run("success_path_releases_pinned_tracker_post_prerequest", func(t *testing.T) {
		t.Parallel()
		trackerV1 := &recordingReservationTracker{}
		trackerV2 := &recordingReservationTracker{}

		fc := &reservationSwappingFlowController{
			dispatchedTracker: trackerV1,
			fallbackTracker:   trackerV2,
		}
		candidates := &fcmocks.MockEndpointCandidates{Candidates: []fwkdl.Endpoint{dlEp}}
		ac := NewFlowControlAdmissionController(fc, "test-pool", candidates)
		ds := datastore.NewDatastore(t.Context(), nil)
		director := NewDirectorWithConfig(ds, &fixedScheduler{ep: schedEp}, ac, candidates, NewConfig(), "test-pool")

		reqCtx := &handlers.RequestContext{
			TargetModelName: "model-a",
			Request: &handlers.Request{
				ID:       "req-success-1",
				Headers:  map[string]string{},
				Metadata: map[string]any{},
			},
		}
		_, err := director.HandleRequest(t.Context(), reqCtx, &fwkrequest.InferenceRequestBody{Model: "model-a"})
		require.NoError(t, err)

		assert.Equal(t, []string{"req-success-1"}, trackerV1.releasedIDs())
		assert.Empty(t, trackerV2.releasedIDs())
	})

	t.Run("early_exit_releases_pinned_tracker_via_defer", func(t *testing.T) {
		t.Parallel()
		trackerV1 := &recordingReservationTracker{}
		trackerV2 := &recordingReservationTracker{}

		fc := &reservationSwappingFlowController{
			dispatchedTracker: trackerV1,
			fallbackTracker:   trackerV2,
		}
		emptyCandidates := &fcmocks.MockEndpointCandidates{}
		ac := NewFlowControlAdmissionController(fc, "test-pool", emptyCandidates)
		ds := datastore.NewDatastore(t.Context(), nil)
		director := NewDirectorWithConfig(ds, &fixedScheduler{ep: schedEp}, ac, emptyCandidates, NewConfig(), "test-pool")

		reqCtx := &handlers.RequestContext{
			TargetModelName: "model-a",
			Request: &handlers.Request{
				ID:       "req-early-exit-1",
				Headers:  map[string]string{},
				Metadata: map[string]any{},
			},
		}
		_, err := director.HandleRequest(t.Context(), reqCtx, &fwkrequest.InferenceRequestBody{Model: "model-a"})
		require.Error(t, err)

		assert.Equal(t, []string{"req-early-exit-1"}, trackerV1.releasedIDs())
		assert.Empty(t, trackerV2.releasedIDs())
	})
}
