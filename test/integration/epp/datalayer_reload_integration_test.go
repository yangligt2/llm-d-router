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

package epp

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/extractor/mocks"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/notifications"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
	eppharness "github.com/llm-d/llm-d-router/test/framework/epp/harness"
)

type customTypedNotificationExtractor struct {
	*mocks.NotificationExtractor
	typeName string
}

func (e *customTypedNotificationExtractor) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: e.typeName, Name: e.NotificationExtractor.TypedName().Name}
}

func TestIntegrationDataLayerRuntimeOnlineNotificationReconfigure(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short runMode")
	}

	nsName := "epp-dl-reload-" + uuid.New().String()[:8]
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
	require.NoError(t, eppharness.K8sClient().Create(context.Background(), ns))
	t.Cleanup(func() {
		_ = eppharness.K8sClient().Delete(context.Background(), ns)
		metrics.Reset()
	})

	mgr, mgrClient := setupTestManager(t, eppharness.Config(), nsName)

	ctx, cancel := context.WithTimeout(context.Background(), testContextTimeout)
	t.Cleanup(cancel)

	rt := datalayer.NewRuntime(100 * time.Millisecond)
	epSrc := notifications.NewEndpointDataSource(notifications.EndpointNotificationSourceType, "ep-src")
	epExt := mocks.NewEndpointExtractor("ep-ext")
	initCfg := &datalayer.Config{
		Sources: []datalayer.DataSourceConfig{
			{Plugin: epSrc, Extractors: []fwkplugin.Plugin{epExt}},
		},
	}
	require.NoError(t, rt.Configure(initCfg, eppharness.Logger()))
	require.NoError(t, rt.Start(ctx, mgr))
	require.NoError(t, rt.CheckReady())

	startManagerAndWaitForSync(ctx, t, mgr)

	// Pre-populate a Pod in the cluster before any Pod notification source is configured.
	pod := newTestPod("preexisting-pod", nsName)
	require.NoError(t, mgrClient.Create(ctx, pod))

	// Step 1: Reject unmapped bogus GVK during Compile before binding any controller on mgr.
	bogusGVK := schema.GroupVersionKind{Group: "nonexistent.llm-d.ai", Version: "v1alpha99", Kind: "MissingResource"}
	bogusSrc := notifications.NewK8sNotificationSource(notifications.NotificationSourceType, "bogus-src", bogusGVK)
	bogusExt := mocks.NewNotificationExtractor("bogus-ext").WithGVK(bogusGVK)
	_, err := rt.Compile(&datalayer.Config{
		Sources: []datalayer.DataSourceConfig{
			{Plugin: bogusSrc, Extractors: []fwkplugin.Plugin{bogusExt}},
		},
	}, nil, eppharness.Logger(), nil)
	require.Error(t, err)

	// Step 2: Dynamically bind Pod NotificationSource on the running manager; WarmAndVerifyPlan syncs initial Pod list.
	podGVK := schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}
	podSrc := notifications.NewK8sNotificationSource(notifications.NotificationSourceType, "pod-watcher", podGVK)
	podExt1 := mocks.NewNotificationExtractor("pod-ext-1").WithGVK(podGVK)
	ownerTokens := func(name string) string { return name + "@core1" }

	cfgWithPod1 := &datalayer.Config{
		Sources: []datalayer.DataSourceConfig{
			{Plugin: podSrc, Extractors: []fwkplugin.Plugin{podExt1}},
		},
	}
	plan1, err := rt.Compile(cfgWithPod1, nil, eppharness.Logger(), ownerTokens)
	require.NoError(t, err)
	require.NoError(t, rt.WarmAndVerifyPlan(ctx, plan1, cacheSyncTimeout))
	require.NoError(t, rt.CommitPlan(ctx, plan1, eppharness.Logger()))
	require.NoError(t, rt.CheckReady())

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, len(podExt1.GetEvents()), 1)
	}, eventWaitTimeout, cacheSyncInterval)
	ext1CountAfterBind := len(podExt1.GetEvents())

	// Step 3: Add second Pod extractor on the already-bound GVK controller; CommitPlan replays cached Pod ONLY to podExt2!
	podExt2 := &customTypedNotificationExtractor{
		NotificationExtractor: mocks.NewNotificationExtractor("pod-ext-2").WithGVK(podGVK),
		typeName:              "second-mock-notification-extractor",
	}
	cfgWithBoth := &datalayer.Config{
		Sources: []datalayer.DataSourceConfig{
			{Plugin: podSrc, Extractors: []fwkplugin.Plugin{podExt1, podExt2}},
		},
	}
	plan2, err := rt.Compile(cfgWithBoth, nil, eppharness.Logger(), ownerTokens)
	require.NoError(t, err)
	require.NoError(t, rt.WarmAndVerifyPlan(ctx, plan2, cacheSyncTimeout))
	require.NoError(t, rt.CommitPlan(ctx, plan2, eppharness.Logger()))

	assert.Equal(t, ext1CountAfterBind, len(podExt1.GetEvents()))
	assert.GreaterOrEqual(t, len(podExt2.GetEvents()), 1)

	// Step 4: Remove Pod NotificationSource; controller goes dormant and subsequent Pod updates trigger neither extractor.
	plan3, err := rt.Compile(initCfg, nil, eppharness.Logger(), ownerTokens)
	require.NoError(t, err)
	require.NoError(t, rt.WarmAndVerifyPlan(ctx, plan3, cacheSyncTimeout))
	require.NoError(t, rt.CommitPlan(ctx, plan3, eppharness.Logger()))

	ext2CountBeforeUpdate := len(podExt2.GetEvents())
	require.NoError(t, updatePod(ctx, mgrClient, pod))
	assert.Equal(t, ext1CountAfterBind, len(podExt1.GetEvents()))
	assert.Equal(t, ext2CountBeforeUpdate, len(podExt2.GetEvents()))
}
