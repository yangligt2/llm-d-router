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

package runner

import (
	"context"
	"fmt"
	"sync"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/llm-d/llm-d-router/internal/runnable"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/statesync"
)

type peerDiscoveryController struct {
	servingCtx context.Context
	mgr        ctrl.Manager

	mu          sync.Mutex
	runCtx      context.Context
	activeDisc  fwkdl.PeerDiscovery
	activeStore fwkdl.PeerSource
	cancelFn    context.CancelFunc
	doneCh      chan struct{}
}

type stagedPeerDiscovery struct {
	ctrl     *peerDiscoveryController
	disc     fwkdl.PeerDiscovery
	reused   bool
	store    fwkdl.PeerSource
	cancelFn context.CancelFunc
	doneCh   chan struct{}
	finished bool
}

func newPeerDiscoveryController(servingCtx context.Context, mgr ctrl.Manager) *peerDiscoveryController {
	return &peerDiscoveryController{
		servingCtx: servingCtx,
		mgr:        mgr,
	}
}

func (c *peerDiscoveryController) setupInitial(disc fwkdl.PeerDiscovery, syncer fwkplugin.Plugin) error {
	peerStore := statesync.NewMemoryPeerStore()
	connectPeerStoreToSyncer(peerStore, syncer)

	c.mu.Lock()
	c.activeDisc = disc
	c.activeStore = peerStore
	c.mu.Unlock()

	return c.mgr.Add(runnable.NoLeaderElection(c))
}

func (c *peerDiscoveryController) Start(ctx context.Context) error {
	c.mu.Lock()
	c.runCtx = ctx
	disc := c.activeDisc
	store, _ := c.activeStore.(*statesync.MemoryPeerStore)
	var done chan struct{}
	if disc != nil && store != nil && c.cancelFn == nil {
		childCtx, cancel := context.WithCancel(ctx)
		done = make(chan struct{})
		c.cancelFn = cancel
		c.doneCh = done
		notifier := fwkdl.NewPeerNotifier(store)
		go func() {
			defer close(done)
			_ = disc.Start(childCtx, notifier)
		}()
	} else {
		done = c.doneCh
	}
	c.mu.Unlock()

	<-ctx.Done()

	c.mu.Lock()
	cancel := c.cancelFn
	waitDone := c.doneCh
	c.cancelFn = nil
	c.doneCh = nil
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if waitDone != nil {
		<-waitDone
	} else if done != nil {
		<-done
	}
	return nil
}

func (c *peerDiscoveryController) parentContext() context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.runCtx != nil {
		return c.runCtx
	}
	if c.servingCtx != nil {
		return c.servingCtx
	}
	return context.Background()
}

func (c *peerDiscoveryController) stage(
	ctx context.Context,
	disc fwkdl.PeerDiscovery,
	readinessTimeout time.Duration,
) (*stagedPeerDiscovery, error) {
	if c == nil {
		return nil, nil //nolint:nilnil // peer discovery controller is absent in file-discovery mode
	}
	c.mu.Lock()
	prevDisc := c.activeDisc
	prevStore := c.activeStore
	c.mu.Unlock()

	if disc == nil {
		return &stagedPeerDiscovery{ctrl: c}, nil
	}
	if disc == prevDisc {
		return &stagedPeerDiscovery{
			ctrl:   c,
			disc:   disc,
			reused: true,
			store:  prevStore,
		}, nil
	}

	store := statesync.NewMemoryPeerStore()
	notifier := fwkdl.NewPeerNotifier(store)
	childCtx, cancel := context.WithCancel(c.parentContext())
	done := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		defer close(done)
		if err := disc.Start(childCtx, notifier); err != nil && childCtx.Err() == nil {
			errCh <- err
		}
	}()

	if readinessTimeout <= 0 {
		readinessTimeout = defaultReloadReadinessTimeout
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, readinessTimeout)
	defer waitCancel()

	select {
	case <-disc.Ready():
	case err := <-errCh:
		cancel()
		<-done
		return nil, fmt.Errorf("peer discovery %s failed to start: %w", disc.TypedName(), err)
	case <-waitCtx.Done():
		cancel()
		<-done
		return nil, fmt.Errorf("peer discovery %s readiness timed out after %s: %w", disc.TypedName(), readinessTimeout, waitCtx.Err())
	}

	return &stagedPeerDiscovery{
		ctrl:     c,
		disc:     disc,
		store:    store,
		cancelFn: cancel,
		doneCh:   done,
	}, nil
}

func (s *stagedPeerDiscovery) abort() {
	if s == nil || s.finished {
		return
	}
	s.finished = true
	if s.cancelFn != nil {
		s.cancelFn()
	}
	if s.doneCh != nil {
		<-s.doneCh
	}
}

func (s *stagedPeerDiscovery) commit(syncer fwkplugin.Plugin) {
	if s == nil || s.finished {
		return
	}
	s.finished = true

	if s.reused {
		if s.store != nil {
			connectPeerStoreToSyncer(s.store, syncer)
		}
		return
	}

	s.ctrl.mu.Lock()
	oldCancel := s.ctrl.cancelFn
	oldDone := s.ctrl.doneCh
	s.ctrl.activeDisc = s.disc
	s.ctrl.activeStore = s.store
	s.ctrl.cancelFn = s.cancelFn
	s.ctrl.doneCh = s.doneCh
	s.ctrl.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}
	if oldDone != nil {
		<-oldDone
	}

	if s.disc != nil && s.store != nil {
		connectPeerStoreToSyncer(s.store, syncer)
	}
}

func connectPeerStoreToSyncer(source fwkdl.PeerSource, syncer fwkplugin.Plugin) {
	consumer, ok := syncer.(fwkdl.PeerConsumer)
	if !ok {
		setupLog.Info("Peer discovery is configured but no cross-replica syncer consumes the peer set",
			"syncerConfigured", syncer != nil)
		return
	}
	consumer.SetPeerSource(source)
	setupLog.Info("Connected the peer set to the cross-replica syncer",
		"syncer", syncer.TypedName().String())
}
