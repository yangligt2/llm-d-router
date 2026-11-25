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
	"context"
	"io"
	"sync/atomic"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
)

type stubSnapshotDirector struct {
	id           string
	handleReqCnt atomic.Int32
	respHdrCnt   atomic.Int32
	respBodyCnt  atomic.Int32
	afterReqHook func()
}

func (d *stubSnapshotDirector) HandleRequest(_ context.Context, reqCtx *RequestContext, body *fwkrequest.InferenceRequestBody) (*RequestContext, error) {
	d.handleReqCnt.Add(1)
	reqCtx.IncomingModelName = body.Model
	reqCtx.TargetModelName = body.Model
	reqCtx.TargetPod = &fwkdl.EndpointMetadata{Address: "10.0.0.1", Port: "8000"}
	reqCtx.TargetEndpoint = "10.0.0.1:8000"
	if d.afterReqHook != nil {
		d.afterReqHook()
	}
	return reqCtx, nil
}

func (d *stubSnapshotDirector) HandleResponseHeader(_ context.Context, reqCtx *RequestContext) *RequestContext {
	d.respHdrCnt.Add(1)
	return reqCtx
}

func (d *stubSnapshotDirector) HandleResponseBody(_ context.Context, reqCtx *RequestContext, _ bool) *RequestContext {
	d.respBodyCnt.Add(1)
	return reqCtx
}

func (d *stubSnapshotDirector) GetRandomEndpoint() *fwkdl.EndpointMetadata {
	return &fwkdl.EndpointMetadata{Address: "10.0.0.1", Port: "8000"}
}

func (d *stubSnapshotDirector) GetRandomDecodeEndpoint() *fwkdl.EndpointMetadata {
	return &fwkdl.EndpointMetadata{Address: "10.0.0.1", Port: "8000"}
}

type stubSnapshotParser struct{}

func (stubSnapshotParser) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "stub-parser", Name: "stub-parser"}
}

func (stubSnapshotParser) Claims() fwkrh.Claims { return fwkrh.Claims{} }

func (stubSnapshotParser) ParseRequest(_ context.Context, _ []byte, _ map[string]string) (*fwkrh.ParseResult, error) {
	return &fwkrh.ParseResult{
		Body: &fwkrequest.InferenceRequestBody{Model: "llama", Stream: true},
	}, nil
}

func (stubSnapshotParser) ParseResponse(_ context.Context, _ []byte, _ map[string]string, _ bool) (*fwkrh.ParsedResponse, error) {
	return &fwkrh.ParsedResponse{}, nil
}

type swappableProvider struct {
	current atomic.Pointer[StreamSnapshot]
}

func (p *swappableProvider) AcquireStreamSnapshot() *StreamSnapshot {
	return p.current.Load()
}

type chanProcessServer struct {
	ctx  context.Context
	in   chan *extProcPb.ProcessingRequest
	sent []*extProcPb.ProcessingResponse
}

func (c *chanProcessServer) Send(resp *extProcPb.ProcessingResponse) error {
	c.sent = append(c.sent, resp)
	return nil
}

func (c *chanProcessServer) Recv() (*extProcPb.ProcessingRequest, error) {
	req, ok := <-c.in
	if !ok {
		return nil, io.EOF
	}
	return req, nil
}

func (c *chanProcessServer) SetHeader(metadata.MD) error  { return nil }
func (c *chanProcessServer) SendHeader(metadata.MD) error { return nil }
func (c *chanProcessServer) SetTrailer(metadata.MD)       {}
func (c *chanProcessServer) Context() context.Context     { return c.ctx }
func (c *chanProcessServer) SendMsg(any) error            { return nil }
func (c *chanProcessServer) RecvMsg(any) error            { return nil }

func TestStreamingServerPinsSnapshotAcrossMidStreamSwap(t *testing.T) {
	parserReg := NewParserRegistry([]fwkrh.Parser{stubSnapshotParser{}}, logr.Discard())
	provider := &swappableProvider{}

	var gen1ReleasedAfterRespBody atomic.Bool
	var gen2Released atomic.Bool
	dir2 := &stubSnapshotDirector{id: "gen2"}
	snap2 := NewStreamSnapshot(dir2, parserReg, nil, nil, func() {
		gen2Released.Store(true)
	})

	dir1 := &stubSnapshotDirector{
		id: "gen1",
		afterReqHook: func() {
			// Swap provider to Generation 2 while Stream 1 is between RequestBody and ResponseHeaders.
			provider.current.Store(snap2)
		},
	}
	snap1 := NewStreamSnapshot(dir1, parserReg, nil, nil, func() {
		gen1ReleasedAfterRespBody.Store(dir1.respBodyCnt.Load() == 1)
	})
	provider.current.Store(snap1)

	srv := NewStreamingServer(nil, dir1, parserReg, 4096)
	srv.SetSnapshotProvider(provider)

	// Stream 1 starts on Generation 1, triggers swap to Generation 2 after HandleRequest,
	// and then receives ResponseHeaders and ResponseBody.
	stream1 := &chanProcessServer{
		ctx: t.Context(),
		in:  make(chan *extProcPb.ProcessingRequest, 4),
	}
	stream1.in <- &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extProcPb.HttpHeaders{
				Headers: &corev3.HeaderMap{
					Headers: []*corev3.HeaderValue{
						{Key: ":method", RawValue: []byte("POST")},
						{Key: ":path", RawValue: []byte("/v1/chat/completions")},
					},
				},
			},
		},
	}
	stream1.in <- &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_RequestBody{
			RequestBody: &extProcPb.HttpBody{Body: []byte(`{"model":"llama"}`), EndOfStream: true},
		},
	}
	stream1.in <- &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_ResponseHeaders{
			ResponseHeaders: &extProcPb.HttpHeaders{
				Headers: &corev3.HeaderMap{
					Headers: []*corev3.HeaderValue{
						{Key: ":status", RawValue: []byte("200")},
						{Key: "content-type", RawValue: []byte("text/event-stream")},
					},
				},
			},
		},
	}
	stream1.in <- &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_ResponseBody{
			ResponseBody: &extProcPb.HttpBody{Body: []byte("data: [DONE]\n\n"), EndOfStream: true},
		},
	}
	close(stream1.in)

	require.NoError(t, srv.Process(stream1))

	assert.Equal(t, int32(1), dir1.handleReqCnt.Load())
	assert.Equal(t, int32(1), dir1.respHdrCnt.Load())
	assert.Equal(t, int32(1), dir1.respBodyCnt.Load())
	assert.True(t, gen1ReleasedAfterRespBody.Load(), "snapshot release must run after HandleResponseBody completes")

	assert.Zero(t, dir2.handleReqCnt.Load())
	assert.Zero(t, dir2.respHdrCnt.Load())
	assert.Zero(t, dir2.respBodyCnt.Load())

	// Subsequent Stream 2 enters on Generation 2 and abnormally disconnects before ResponseBody;
	// cleanup HandleResponseBody must run on Generation 2 before snap2.Release().
	stream2 := &chanProcessServer{
		ctx: t.Context(),
		in:  make(chan *extProcPb.ProcessingRequest, 4),
	}
	stream2.in <- &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extProcPb.HttpHeaders{
				Headers: &corev3.HeaderMap{
					Headers: []*corev3.HeaderValue{
						{Key: ":method", RawValue: []byte("POST")},
						{Key: ":path", RawValue: []byte("/v1/chat/completions")},
					},
				},
			},
		},
	}
	stream2.in <- &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_RequestBody{
			RequestBody: &extProcPb.HttpBody{Body: []byte(`{"model":"llama"}`), EndOfStream: true},
		},
	}
	close(stream2.in)

	require.NoError(t, srv.Process(stream2))
	assert.Equal(t, int32(1), dir2.handleReqCnt.Load())
	assert.Equal(t, int32(1), dir2.respBodyCnt.Load(), "abnormal stream termination must run cleanup on pinned snapshot")
	assert.True(t, gen2Released.Load())
}
