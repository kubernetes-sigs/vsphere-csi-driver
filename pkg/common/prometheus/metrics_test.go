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

package prometheus

import (
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

const pendingIndependentModeMetric = "vsphere_csi_vks_pvc_pending_independent_mode"

// pendingIndependentModeValue reads the metric as a scrape would. It returns false when the
// series is not registered.
func pendingIndependentModeValue(t *testing.T) (float64, bool) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() == pendingIndependentModeMetric {
			return family.GetMetric()[0].GetGauge().GetValue(), true
		}
	}
	return 0, false
}

func TestSetVKSPVCPendingIndependentMode(t *testing.T) {
	// Use an isolated registry and registration state so the test is repeatable (-count=N) and
	// independent of other tests. Restore the globals afterwards (the Once is never copied, only reset).
	origRegisterer, origGatherer := prometheus.DefaultRegisterer, prometheus.DefaultGatherer
	reg := prometheus.NewRegistry()
	prometheus.DefaultRegisterer, prometheus.DefaultGatherer = reg, reg
	registerVKSPVCPendingIndependentMode = sync.Once{}
	t.Cleanup(func() {
		prometheus.DefaultRegisterer, prometheus.DefaultGatherer = origRegisterer, origGatherer
		registerVKSPVCPendingIndependentMode = sync.Once{}
	})

	if _, found := pendingIndependentModeValue(t); found {
		t.Fatal("the metric must be absent before the first count is published")
	}
	for _, want := range []int{3, 1, 0} {
		SetVKSPVCPendingIndependentMode(want)
		got, found := pendingIndependentModeValue(t)
		if !found || got != float64(want) {
			t.Fatalf("after publishing %d: value %v, found %v", want, got, found)
		}
	}
}
