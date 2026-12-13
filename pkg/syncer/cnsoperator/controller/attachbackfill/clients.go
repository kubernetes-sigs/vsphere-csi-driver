/*
Copyright 2026 The Kubernetes Authors.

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

package attachbackfill

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// newBackfillRestConfig returns a copy of the base config whose requests are limited to the
// backfill's own budget. All clients built from the returned config share one token bucket, so the
// total request rate of the backfill's per-PVC work stays at backfillClientQPS, whichever client
// makes the call. The base config is not changed.
func newBackfillRestConfig(base *rest.Config) *rest.Config {
	cfg := rest.CopyConfig(base)
	cfg.QPS = backfillClientQPS
	cfg.Burst = backfillClientBurst
	cfg.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(backfillClientQPS, backfillClientBurst)
	return cfg
}

// newResolverClients returns the clientset and the controller-runtime client that the resolver
// uses. Both are built from the same rate-limited config.
func newResolverClients(cfg *rest.Config, scheme *runtime.Scheme) (kubernetes.Interface, client.Client, error) {
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	crClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, err
	}
	return clientset, crClient, nil
}
