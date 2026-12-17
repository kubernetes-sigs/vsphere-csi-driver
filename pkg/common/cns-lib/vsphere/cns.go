/*
Copyright 2019 The Kubernetes Authors.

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

package vsphere

import (
	"context"
	"errors"
	"fmt"

	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/cns"
	"github.com/vmware/govmomi/vim25"
	"golang.org/x/sync/singleflight"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// ErrVCenterConnectionChanged is returned by ConnectCnsClient when the vCenter connection was
// replaced or closed while the CNS client was being built. The caller can retry.
var ErrVCenterConnectionChanged = errors.New("the vCenter connection changed while the CNS client was being created")

// NewCnsClient creates a new CNS client
func NewCnsClient(ctx context.Context, c *vim25.Client) (*cns.Client, error) {
	log := logger.GetLogger(ctx)
	cnsClient, err := cns.NewClient(ctx, c)
	if err != nil {
		log.Errorf("failed to create a new client for CNS. err: %v", err)
		return nil, err
	}
	cnsClient.RoundTripper = &MetricRoundTripper{clientName: "cns", roundTripper: cnsClient.RoundTripper}
	return cnsClient, nil
}

// ConnectCnsClient connects to vCenter and returns the CNS client to use for one operation.
//
// Callers must make their CNS calls on the returned client, never on vc.CnsClient. Disconnect,
// which runs on a configuration reload, sets vc.CnsClient to nil under ClientMutex, and a caller
// that reads the field again after connecting can find it nil and crash.
//
// Performance: in the common case this takes ClientMutex once, the same hold Connect takes, and
// reads the CNS client in it. Building a CNS client is an HTTP request to vCenter
// (cns.NewClient fetches the vSAN service version), so this path never builds it under
// ClientMutex: it builds outside the lock, and only when there is no CNS client yet, that is on
// the first call and after a disconnect. Concurrent callers that find no client share one build
// (see cnsClientBuilds). Do not move the build under the lock. When connect() logs in again,
// updateDependentClients drops the CNS client rather than rebuilding it under the lock, so the
// next call builds it here.
func (vc *VirtualCenter) ConnectCnsClient(ctx context.Context) (*cns.Client, error) {
	_, cnsClient, err := vc.ConnectCnsClients(ctx)
	return cnsClient, err
}

// ConnectCnsClients is ConnectCnsClient for callers that also need the vim client, for example to
// read the session or ServiceContent. Both come from the same ClientMutex hold, so the caller does
// not take the lock again to read vc.Client. Use the returned clients, never the fields.
//
// If a reload replaces or closes the connection while a CNS client is being built, the built
// client belongs to a session that is gone, so it is dropped and the build is retried once on the
// new connection. That can only happen right after a reload; the common path never retries.
func (vc *VirtualCenter) ConnectCnsClients(ctx context.Context) (*govmomi.Client, *cns.Client, error) {
	vimClient, cnsClient, err := vc.connectCnsClientsOnce(ctx)
	if errors.Is(err, ErrVCenterConnectionChanged) {
		vimClient, cnsClient, err = vc.connectCnsClientsOnce(ctx)
	}
	return vimClient, cnsClient, err
}

func (vc *VirtualCenter) connectCnsClientsOnce(ctx context.Context) (*govmomi.Client, *cns.Client, error) {
	// The logger is fetched only on the paths that log: it allocates, and the common path runs once
	// per CNS operation.
	vimClient, cnsClient, err := vc.connectAndReadCnsClient(ctx)
	if err != nil {
		logger.GetLogger(ctx).Errorf("failed to connect to Virtual Center host %q with err: %v", vc.Config.Host, err)
		return nil, nil, err
	}
	if cnsClient != nil {
		return vimClient, cnsClient, nil
	}

	// Built outside ClientMutex: this is an HTTP request to vCenter.
	built, err := buildCnsClient(ctx, vimClient)
	if err != nil {
		logger.GetLogger(ctx).Errorf("failed to create CNS client on vCenter host %q with err: %v", vc.Config.Host, err)
		return nil, nil, err
	}

	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	if vc.Client != vimClient {
		// Disconnected or reconnected while building: built talks to a session that is gone.
		return nil, nil, fmt.Errorf("vCenter %q: %w", vc.Config.Host, ErrVCenterConnectionChanged)
	}
	if vc.CnsClient != nil {
		// Another caller installed one first; use it so every caller shares one client.
		return vimClient, vc.CnsClient, nil
	}
	vc.CnsClient = built
	return vimClient, built, nil
}

// cnsClientBuilds collapses concurrent CNS client builds for one vim client into one request to
// vCenter. After a reload, every in-flight operation finds no CNS client at once; without this,
// each would fetch the vSAN service version and all but one result would be dropped.
//
// It is keyed by the vim client's address. A caller holds that client for the whole build, so the
// address cannot be reused by another client while a build for it is in flight. Sharing a result
// across callers is safe with respect to their contexts: cns.NewClient does not use its context.
var cnsClientBuilds singleflight.Group

// newCnsClientForConnect builds the CNS client for ConnectCnsClient. Tests replace it to count
// builds.
var newCnsClientForConnect = NewCnsClient

// buildCnsClient builds a CNS client on vimClient, sharing the build with concurrent callers for
// the same vim client. The caller must not hold ClientMutex.
func buildCnsClient(ctx context.Context, vimClient *govmomi.Client) (*cns.Client, error) {
	v, err, _ := cnsClientBuilds.Do(fmt.Sprintf("%p", vimClient), func() (interface{}, error) {
		return newCnsClientForConnect(ctx, vimClient.Client)
	})
	if err != nil {
		return nil, err
	}
	return v.(*cns.Client), nil
}

// connectAndReadCnsClient runs Connect and, in the same ClientMutex hold, reads the vim client it
// verified and the current CNS client, which is nil if none has been built yet.
func (vc *VirtualCenter) connectAndReadCnsClient(ctx context.Context) (*govmomi.Client, *cns.Client, error) {
	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	if err := vc.connectLocked(ctx); err != nil {
		return nil, nil, err
	}
	if vc.Client == nil {
		return nil, nil, fmt.Errorf("vCenter %q has no client after connecting", vc.Config.Host)
	}
	return vc.Client, vc.CnsClient, nil
}

// ConnectCns connects to vCenter and makes sure a CNS client exists.
//
// Prefer ConnectCnsClient and make the CNS call on the client it returns: reading vc.CnsClient
// after this returns can find it nil if a Disconnect ran in between.
func (vc *VirtualCenter) ConnectCns(ctx context.Context) error {
	_, err := vc.ConnectCnsClient(ctx)
	return err
}

// DisconnectCns destroys the CNS client for the virtual center.
func (vc *VirtualCenter) DisconnectCns(ctx context.Context) {
	log := logger.GetLogger(ctx)
	vc.ClientMutex.Lock()
	defer vc.ClientMutex.Unlock()
	if vc.CnsClient == nil {
		log.Info("CnsClient wasn't connected, ignoring")
	} else {
		vc.CnsClient = nil
	}
}
