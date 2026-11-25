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

package p2p

import (
	"encoding/json"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

func TestP2PSyncerReload_RetainsListenerAndUpdatesTimings(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := strconv.Itoa(probe.Addr().(*net.TCPAddr).Port)
	require.NoError(t, probe.Close())

	handle := fwkplugin.NewEppHandle(t.Context(), nil)
	raw1, err := P2PSyncerFactory("p2p", json.NewDecoder(strings.NewReader(
		`{"port":"`+port+`","stateTTL":"2s","refreshInterval":"100ms"}`)), handle)
	require.NoError(t, err)
	s1 := raw1.(*P2PSyncer)
	t.Cleanup(func() { _ = s1.Close() })

	s1.listenAddress = "127.0.0.1:" + port
	require.NoError(t, s1.Start(t.Context()))
	origListener := s1.listener
	require.NotNil(t, origListener)

	// Invalid reload (refreshInterval >= stateTTL) fails without mutating timings.
	_, _, err = s1.Reload(json.NewDecoder(strings.NewReader(
		`{"port":"`+port+`","stateTTL":"500ms","refreshInterval":"500ms"}`)), handle)
	require.Error(t, err)
	assert.Equal(t, 2*time.Second, s1.stateTTL())
	assert.Equal(t, 100*time.Millisecond, s1.refreshInterval())

	// Changing TCP port signals factory fallback.
	_, _, err = s1.Reload(json.NewDecoder(strings.NewReader(
		`{"port":"42430","stateTTL":"2s","refreshInterval":"100ms"}`)), handle)
	require.ErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)

	// Reload on the same port retains the live syncer and listener, deferring timing updates to commitFn.
	raw2, commitFn, err := s1.Reload(json.NewDecoder(strings.NewReader(
		`{"port":"`+port+`","stateTTL":"4s","refreshInterval":"200ms"}`)), handle)
	require.NoError(t, err)
	require.NotNil(t, commitFn)
	assert.Same(t, s1, raw2)
	assert.Equal(t, 2*time.Second, s1.stateTTL())

	commitFn()
	assert.Equal(t, 4*time.Second, s1.stateTTL())
	assert.Equal(t, 200*time.Millisecond, s1.refreshInterval())
	assert.Same(t, origListener, s1.listener)
}
