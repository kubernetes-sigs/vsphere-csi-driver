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

package apigate

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// reasonWaiting is the Event reason sent while a requirement is not usable.
	reasonWaiting = "WaitingForAPI"
	// reasonReady is the Event reason sent once every requirement is usable.
	reasonReady = "APIsReady"
)

// Timings of the wait loop. They are variables so tests can shorten them.
var (
	initialRetryDelay = 2 * time.Second
	maxRetryDelay     = 30 * time.Second
	// checkTimeout bounds a single API call so a hung API server cannot stall the loop.
	checkTimeout = 30 * time.Second
	// eventRepeatInterval is how often an unchanged failure is sent again as an Event.
	eventRepeatInterval = 2 * time.Minute
)

// failure describes why one requirement is not usable yet.
type failure struct {
	req    Requirement
	reason string
}

func (f failure) String() string {
	return fmt.Sprintf("%s is not usable (%s); needed by %s", gvrString(f.req.GVR), f.reason, f.req.Reason)
}

// eventState remembers the last Event sent for a requirement so repeats are limited.
type eventState struct {
	reason string
	sentAt time.Time
}

// Wait blocks until every requirement in reqs is usable, or ctx ends.
//
// It rechecks only the requirements that are still failing, with a growing
// delay between rounds. Each attempt is logged. A Warning Event is sent when a
// requirement's failure reason changes and at most once per eventRepeatInterval
// otherwise; a Normal Event is sent when all requirements pass. When ctx ends,
// the returned error lists the requirements that were still failing.
func Wait(ctx context.Context, dyn dynamic.Interface, disc discovery.DiscoveryInterface,
	reqs []Requirement, rec Recorder) error {
	log := logger.GetLogger(ctx)
	pending := reqs
	sent := make(map[schema.GroupVersionResource]eventState, len(reqs))
	delay := initialRetryDelay

	for attempt := 1; ; attempt++ {
		failures := checkAll(ctx, dyn, disc, pending)
		if len(failures) == 0 {
			log.Infof("All %d required APIs are usable after %d attempt(s)", len(reqs), attempt)
			rec.Normal(reasonReady, fmt.Sprintf("All %d required APIs are usable", len(reqs)))
			return nil
		}

		pending = pending[:0:0]
		for _, f := range failures {
			pending = append(pending, f.req)
			log.Infof("Attempt %d: %s", attempt, f)
			sendWarning(rec, sent, f)
		}
		log.Infof("Attempt %d: %d of %d required APIs are not usable, retrying in %v",
			attempt, len(failures), len(reqs), delay)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("gave up waiting for required APIs: %w; still failing: %s",
				ctx.Err(), joinFailures(failures))
		case <-timer.C:
		}
		delay = min(delay*2, maxRetryDelay)
	}
}

// checkAll runs every check once and returns the failing requirements in input order.
//
// An entry that names a capability is skipped while that capability is not activated.
func checkAll(ctx context.Context, dyn dynamic.Interface, disc discovery.DiscoveryInterface,
	reqs []Requirement) []failure {
	log := logger.GetLogger(ctx)
	var failures []failure
	caps := &capabilityReader{dyn: dyn}
	for i, req := range reqs {
		// Once the gate's deadline has passed, report the rest as failing without calling the API server.
		if err := ctx.Err(); err != nil {
			for _, rest := range reqs[i:] {
				failures = append(failures, failure{req: rest, reason: fmt.Sprintf("not checked: %v", err)})
			}
			break
		}
		if req.Capability != "" {
			active, err := caps.activated(ctx, req.Capability)
			if err != nil {
				failures = append(failures, failure{req: req,
					reason: fmt.Sprintf("cannot read capability %s: %v", req.Capability, err)})
				continue
			}
			if !active {
				log.Infof("Skipping %s: capability %s is not activated", gvrString(req.GVR), req.Capability)
				continue
			}
		}
		if reason := checkOne(ctx, dyn, disc, req); reason != "" {
			failures = append(failures, failure{req: req, reason: reason})
		}
	}
	return failures
}

// checkOne returns an empty string when the requirement is usable, or the reason it is not.
func checkOne(ctx context.Context, dyn dynamic.Interface, disc discovery.DiscoveryInterface,
	req Requirement) string {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()

	var err error
	switch req.Check {
	case DiscoveryCheck:
		err = checkDiscovery(ctx, disc, req.GVR)
	default:
		// A one-item list is enough: it fails when the version is not served and,
		// for a version that needs conversion, when the conversion webhook is down.
		_, err = dyn.Resource(req.GVR).List(ctx, metav1.ListOptions{Limit: 1})
	}
	if err == nil {
		return ""
	}
	return classify(err)
}

// checkDiscovery verifies that the group version is served and lists the resource. The request
// uses ctx, so it is bounded by checkTimeout and by the gate's deadline.
func checkDiscovery(ctx context.Context, disc discovery.DiscoveryInterface, gvr schema.GroupVersionResource) error {
	list, err := discovery.ToDiscoveryInterfaceWithContext(disc).
		ServerResourcesForGroupVersionWithContext(ctx, gvr.GroupVersion().String())
	if err != nil {
		return err
	}
	for _, r := range list.APIResources {
		if r.Name == gvr.Resource {
			return nil
		}
	}
	return apierrors.NewNotFound(gvr.GroupResource(), "resource is not listed in "+gvr.GroupVersion().String())
}

// Served reports whether gvr is listed in API discovery. A group version that is not served at all, or that
// is served without the resource, returns false and no error. Code that uses a resource the gate does not
// require calls it to tell "not served yet" apart from "object not found", since a request to a version
// that is not served also returns 404.
func Served(ctx context.Context, disc discovery.DiscoveryInterface, gvr schema.GroupVersionResource) (bool, error) {
	err := checkDiscovery(ctx, disc, gvr)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

// classify turns an API error into the short reason shown to the operator.
func classify(err error) string {
	switch {
	case apierrors.IsNotFound(err) || meta.IsNoMatchError(err):
		return "version not served"
	case apierrors.IsForbidden(err):
		return fmt.Sprintf("forbidden: %v", err)
	case strings.Contains(err.Error(), "conversion webhook"):
		return fmt.Sprintf("conversion webhook failing: %v", err)
	default:
		return err.Error()
	}
}

// sendWarning sends a Warning Event for a failure when its reason changed or the
// last Event for it is older than eventRepeatInterval.
func sendWarning(rec Recorder, sent map[schema.GroupVersionResource]eventState, f failure) {
	last, ok := sent[f.req.GVR]
	if ok && last.reason == f.reason && time.Since(last.sentAt) < eventRepeatInterval {
		return
	}
	rec.Warning(reasonWaiting, f.String())
	sent[f.req.GVR] = eventState{reason: f.reason, sentAt: time.Now()}
}

func joinFailures(failures []failure) string {
	parts := make([]string, 0, len(failures))
	for _, f := range failures {
		parts = append(parts, f.String())
	}
	sort.Strings(parts)
	return strings.Join(parts, "; ")
}

func gvrString(gvr schema.GroupVersionResource) string {
	return gvr.String()
}
