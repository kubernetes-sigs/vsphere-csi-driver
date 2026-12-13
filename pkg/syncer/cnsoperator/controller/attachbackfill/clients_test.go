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
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/client-go/rest"
)

func TestNewBackfillRestConfigHasItsOwnLimiter(t *testing.T) {
	base := &rest.Config{Host: "https://example", QPS: 100, Burst: 100}

	cfg := newBackfillRestConfig(base)

	assert.Equal(t, float32(20), cfg.QPS)
	assert.Equal(t, 20, cfg.Burst)
	assert.NotNil(t, cfg.RateLimiter)
	assert.Equal(t, "https://example", cfg.Host)
	// The default client's config is not changed.
	assert.Equal(t, float32(100), base.QPS)
	assert.Equal(t, 100, base.Burst)
	assert.Nil(t, base.RateLimiter)
}

func TestNewBackfillRestConfigDoesNotShareLimiterWithBase(t *testing.T) {
	base := &rest.Config{Host: "https://example"}
	first := newBackfillRestConfig(base)
	second := newBackfillRestConfig(base)

	assert.NotSame(t, first.RateLimiter, second.RateLimiter)
}

func TestNewResolverClientsShareOneConfig(t *testing.T) {
	cfg := newBackfillRestConfig(&rest.Config{Host: "https://example"})

	clientset, crClient, err := newResolverClients(cfg, resolveScheme(t))

	assert.NoError(t, err)
	assert.NotNil(t, clientset)
	assert.NotNil(t, crClient)
}
