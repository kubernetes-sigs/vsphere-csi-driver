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

package config

import (
	"embed"
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
)

// These tests read the embedded CRDs, so they assert on the shipped artifact rather than a copy.
// Like the CnsRegisterVolume tests, they inspect the schema; they do not evaluate the CEL rules,
// which needs the API server's validation packages.

func loadPolicySyncCRD(t *testing.T, fs embed.FS, name string) *apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	data, err := fs.ReadFile(name)
	require.NoError(t, err)
	crd := &apiextensionsv1.CustomResourceDefinition{}
	require.NoError(t, yaml.UnmarshalStrict(data, crd))
	require.Len(t, crd.Spec.Versions, 1)
	require.NotNil(t, crd.Spec.Versions[0].Schema)
	return crd
}

func loadSyncCRD(t *testing.T) *apiextensionsv1.CustomResourceDefinition {
	return loadPolicySyncCRD(t, EmbedCnsVolumePolicySyncCRFile, EmbedCnsVolumePolicySyncCRFileName)
}

func loadItemCRD(t *testing.T) *apiextensionsv1.CustomResourceDefinition {
	return loadPolicySyncCRD(t, EmbedCnsVolumePolicySyncItemCRFile, EmbedCnsVolumePolicySyncItemCRFileName)
}

func rootSchema(crd *apiextensionsv1.CustomResourceDefinition) apiextensionsv1.JSONSchemaProps {
	return *crd.Spec.Versions[0].Schema.OpenAPIV3Schema
}

// celRules returns the CEL rules of a schema node as rule -> message.
func celRules(p apiextensionsv1.JSONSchemaProps) map[string]string {
	out := map[string]string{}
	for _, v := range p.XValidations {
		out[v.Rule] = v.Message
	}
	return out
}

func rawDefault(p apiextensionsv1.JSONSchemaProps) string {
	if p.Default == nil {
		return ""
	}
	return string(p.Default.Raw)
}

func enumValues(p apiextensionsv1.JSONSchemaProps) []string {
	var out []string
	for _, e := range p.Enum {
		out = append(out, strings.Trim(string(e.Raw), `"`))
	}
	return out
}

func TestCnsVolumePolicySyncCRDShape(t *testing.T) {
	sync := loadSyncCRD(t)
	assert.Equal(t, "cnsvolumepolicysyncs.cns.vmware.com", sync.Name)
	assert.Equal(t, "cns.vmware.com", sync.Spec.Group)
	assert.Equal(t, apiextensionsv1.ClusterScoped, sync.Spec.Scope)
	assert.Equal(t, "CnsVolumePolicySync", sync.Spec.Names.Kind)
	assert.Equal(t, "cnsvolumepolicysyncs", sync.Spec.Names.Plural)
	assert.Equal(t, []string{"cnsvps"}, sync.Spec.Names.ShortNames)
	assert.Equal(t, "v1alpha1", sync.Spec.Versions[0].Name)
	assert.True(t, sync.Spec.Versions[0].Served)
	assert.True(t, sync.Spec.Versions[0].Storage)
	require.NotNil(t, sync.Spec.Versions[0].Subresources)
	assert.NotNil(t, sync.Spec.Versions[0].Subresources.Status, "the parent keeps status in a subresource")

	item := loadItemCRD(t)
	assert.Equal(t, "cnsvolumepolicysyncitems.cns.vmware.com", item.Name)
	assert.Equal(t, apiextensionsv1.NamespaceScoped, item.Spec.Scope)
	assert.Equal(t, "CnsVolumePolicySyncItem", item.Spec.Names.Kind)
	assert.Equal(t, "cnsvolumepolicysyncitems", item.Spec.Names.Plural)
	assert.Equal(t, []string{"cnsvpsitem"}, item.Spec.Names.ShortNames)
	assert.Contains(t, item.Spec.Versions[0].SelectableFields, apiextensionsv1.SelectableField{JSONPath: ".spec.syncUID"})
	// The state label and status.state must change in one write, and the scan creates an item
	// together with its first state. Both need status to be part of the main resource.
	if sub := item.Spec.Versions[0].Subresources; sub != nil {
		assert.Nil(t, sub.Status, "the item must not have a status subresource")
		assert.Nil(t, sub.Scale)
	}
}

// TestCnsVolumePolicySyncCRDEnumsMatchGoTypes keeps the schema and the Go constants the
// controller switches on from drifting apart.
func TestCnsVolumePolicySyncCRDEnumsMatchGoTypes(t *testing.T) {
	status := rootSchema(loadSyncCRD(t)).Properties["status"]
	assert.ElementsMatch(t, []string{
		string(policysyncv1alpha1.SyncPhasePending), string(policysyncv1alpha1.SyncPhaseScanning),
		string(policysyncv1alpha1.SyncPhaseModifying), string(policysyncv1alpha1.SyncPhaseCompleted),
		string(policysyncv1alpha1.SyncPhaseFailed),
	}, enumValues(status.Properties["phase"]))

	itemStatus := rootSchema(loadItemCRD(t)).Properties["status"]
	assert.ElementsMatch(t, []string{
		string(policysyncv1alpha1.VolumeSyncStatePlanned), string(policysyncv1alpha1.VolumeSyncStateAwaitingGuest),
		string(policysyncv1alpha1.VolumeSyncStateInProgress), string(policysyncv1alpha1.VolumeSyncStateSucceeded),
		string(policysyncv1alpha1.VolumeSyncStateFailed), string(policysyncv1alpha1.VolumeSyncStateSkipped),
		string(policysyncv1alpha1.VolumeSyncStateUnresolved),
	}, enumValues(itemStatus.Properties["state"]))
	guest := itemStatus.Properties["guest"]
	assert.ElementsMatch(t, []string{
		string(policysyncv1alpha1.GuestSyncPhasePrepared),
		string(policysyncv1alpha1.GuestSyncPhaseApplied),
		string(policysyncv1alpha1.GuestSyncPhaseFailed),
	}, enumValues(guest.Properties["phase"]))
	assert.ElementsMatch(t, policysyncv1alpha1.GuestFailureReasons, enumValues(guest.Properties["reason"]))
}

// jsonFields lists the JSON field names of a struct, flattening inlined structs.
func jsonFields(typ reflect.Type) []string {
	var out []string
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		tag := strings.Split(f.Tag.Get("json"), ",")
		if len(tag) > 1 && tag[1] == "inline" {
			out = append(out, jsonFields(f.Type)...)
			continue
		}
		if tag[0] == "" || tag[0] == "-" {
			continue
		}
		out = append(out, tag[0])
	}
	sort.Strings(out)
	return out
}

func propertyNames(p apiextensionsv1.JSONSchemaProps) []string {
	var out []string
	for name := range p.Properties {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// TestCnsVolumePolicySyncCRDDeclaresEveryGoField is the guard for the central hazard of an
// embedded CRD. The schema is structural, so a field the CRD does not declare is silently pruned
// on write: the controller would appear to publish it, every write would succeed, and the stored
// object would never carry it. A field added to a Go type without regenerating the CRD fails here.
func TestCnsVolumePolicySyncCRDDeclaresEveryGoField(t *testing.T) {
	sync := rootSchema(loadSyncCRD(t))
	spec := sync.Properties["spec"]
	status := sync.Properties["status"]
	itemRoot := rootSchema(loadItemCRD(t))

	tests := []struct {
		name   string
		schema apiextensionsv1.JSONSchemaProps
		typ    reflect.Type
	}{
		{"sync spec", spec, reflect.TypeOf(policysyncv1alpha1.CnsVolumePolicySyncSpec{})},
		{"sync status", status, reflect.TypeOf(policysyncv1alpha1.CnsVolumePolicySyncStatus{})},
		{"sync summary", status.Properties["summary"], reflect.TypeOf(policysyncv1alpha1.SyncSummary{})},
		{"guest cluster", *status.Properties["guestClusters"].Items.Schema,
			reflect.TypeOf(policysyncv1alpha1.GuestClusterRef{})},
		{"item spec", itemRoot.Properties["spec"], reflect.TypeOf(policysyncv1alpha1.CnsVolumePolicySyncItemSpec{})},
		{"item status", itemRoot.Properties["status"],
			reflect.TypeOf(policysyncv1alpha1.CnsVolumePolicySyncItemStatus{})},
		{"native patch status", itemRoot.Properties["status"].Properties["nativePatch"],
			reflect.TypeOf(policysyncv1alpha1.NativePatchStatus{})},
		{"item guest status", itemRoot.Properties["status"].Properties["guest"],
			reflect.TypeOf(policysyncv1alpha1.GuestSyncStatus{})},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, jsonFields(tc.typ), propertyNames(tc.schema),
				"regenerate the CRD (see the package doc of cnsvolumepolicysync/v1alpha1)")
		})
	}
}

func TestCnsVolumePolicySyncSpecSchema(t *testing.T) {
	root := rootSchema(loadSyncCRD(t))
	assert.Contains(t, root.Required, "spec", "a CR without a spec must be rejected, not treated as a sweep")

	spec := root.Properties["spec"]
	rules := celRules(spec)
	assert.Equal(t, "spec is immutable", rules["self == oldSelf"],
		"a sweep runs once; to sweep again a new CR is created")
	// An empty spec must not sweep every PVC: the admin has to ask for that with allVolumes.
	xor := "(has(self.allVolumes) && self.allVolumes) != (has(self.volumeIDs) && size(self.volumeIDs) > 0)"
	assert.Equal(t, "set exactly one of allVolumes=true or a non-empty volumeIDs", rules[xor])
	assert.Len(t, rules, 2)

	ids := spec.Properties["volumeIDs"]
	require.NotNil(t, ids.MaxItems)
	assert.EqualValues(t, 1000, *ids.MaxItems, "1000 IDs keep the CR within the kubectl annotation limit")
	require.NotNil(t, ids.Items)
	require.NotNil(t, ids.Items.Schema)
	require.NotNil(t, ids.Items.Schema.MinLength)
	require.NotNil(t, ids.Items.Schema.MaxLength)
	assert.EqualValues(t, 1, *ids.Items.Schema.MinLength)
	assert.EqualValues(t, 64, *ids.Items.Schema.MaxLength)
	// MinLength alone admits " ": an ID must not be empty after trimming, or the "exactly one
	// of" rule would admit a spec that covers nothing.
	assert.Equal(t, `^\S+$`, ids.Items.Schema.Pattern)
	require.NotNil(t, ids.XListType)
	assert.Equal(t, "atomic", *ids.XListType)

	for field, want := range map[string]struct {
		def      string
		min, max *float64
	}{
		"dryRun":                     {def: "false"},
		"allVolumes":                 {def: "false"},
		"volumeIDs":                  {def: "[]"},
		"maxConcurrentModifications": {def: "10", min: ptr(1), max: ptr(200)},
		// At most a week, so time.Duration(m)*time.Minute never overflows.
		"guestTimeoutMinutes": {def: "30", min: ptr(5), max: ptr(10080)},
		"modifyWaitMinutes":   {def: "30", min: ptr(5), max: ptr(10080)},
		// No default: an unset TTL keeps the CR until someone deletes it.
		"ttlSecondsAfterFinished": {def: "", min: ptr(0)},
	} {
		p := spec.Properties[field]
		assert.Equal(t, want.def, rawDefault(p), "default of %s", field)
		assert.Equal(t, want.min, p.Minimum, "minimum of %s", field)
		assert.Equal(t, want.max, p.Maximum, "maximum of %s", field)
	}
}

// The spec validation rule compares the whole object. Exercise the published schema's
// defaulting on both sides of a full-object update through a typed client.
func TestCnsVolumePolicySyncSpecSurvivesTypedUpdate(t *testing.T) {
	spec := rootSchema(loadSyncCRD(t)).Properties["spec"]
	applyDefaults := func(fields map[string]json.RawMessage) {
		for name, property := range spec.Properties {
			if _, present := fields[name]; !present && property.Default != nil {
				fields[name] = property.Default.Raw
			}
		}
	}

	tests := []struct {
		name string
		spec string
	}{
		{"volume IDs with omitted booleans", `volumeIDs: [vol-1]`},
		{"volume IDs with explicit false selector", "allVolumes: false\nvolumeIDs: [vol-1]"},
		{"all volumes with an explicit empty ID list", "allVolumes: true\nvolumeIDs: []"},
		{"all volumes with an omitted ID list", "allVolumes: true\ndryRun: true\nttlSecondsAfterFinished: 0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stored map[string]json.RawMessage
			require.NoError(t, yaml.UnmarshalStrict([]byte(tc.spec), &stored))
			applyDefaults(stored)
			var typed policysyncv1alpha1.CnsVolumePolicySync
			data, err := json.Marshal(map[string]any{"spec": stored})
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(data, &typed))
			typed.Finalizers = []string{"cns.vmware.com/test-cleanup"}
			encoded, err := json.Marshal(&typed)
			require.NoError(t, err)
			var update struct {
				Spec map[string]json.RawMessage `json:"spec"`
			}
			require.NoError(t, json.Unmarshal(encoded, &update))
			applyDefaults(update.Spec)
			require.Equal(t, stored, update.Spec, "the defaulted spec must survive a typed metadata-only update")
		})
	}
}

func ptr(v float64) *float64 { return &v }

// The name is the value of the sync label on every item, and label values are at most 63
// characters.
func TestCnsVolumePolicySyncNameRule(t *testing.T) {
	root := rootSchema(loadSyncCRD(t))
	assert.Equal(t, "name must be at most 63 characters", celRules(root)["size(self.metadata.name) <= 63"])
}

func TestCnsVolumePolicySyncStatusSchema(t *testing.T) {
	status := rootSchema(loadSyncCRD(t)).Properties["status"]
	// Status is bounded: per-volume data lives in the items, never here.
	clusters := status.Properties["guestClusters"]
	require.NotNil(t, clusters.MaxItems)
	assert.EqualValues(t, 256, *clusters.MaxItems)
	require.NotNil(t, clusters.XListType)
	assert.Equal(t, "map", *clusters.XListType)
	assert.Equal(t, []string{"namespace", "name"}, clusters.XListMapKeys)

	unmatched := status.Properties["unmatchedVolumeIDs"]
	require.NotNil(t, unmatched.MaxItems)
	assert.EqualValues(t, 1000, *unmatched.MaxItems, "never longer than spec.volumeIDs")

	conditions := status.Properties["conditions"]
	require.NotNil(t, conditions.XListType)
	assert.Equal(t, "map", *conditions.XListType)
	assert.Equal(t, []string{"type"}, conditions.XListMapKeys)

	// Every bucket is always written, so each is required.
	summary := status.Properties["summary"]
	assert.ElementsMatch(t,
		[]string{"scanned", "inSync", "planned", "inProgress", "succeeded", "failed", "skipped", "unresolved"},
		summary.Required)
	assert.NotContains(t, summary.Required, "unmatched", "unmatched is only set when volumeIDs is")
}

func TestCnsVolumePolicySyncItemSchema(t *testing.T) {
	root := rootSchema(loadItemCRD(t))
	assert.ElementsMatch(t, []string{"spec", "status"}, root.Required,
		"the scan creates an item with its first state in one write")

	spec := root.Properties["spec"]
	assert.Equal(t, "spec is immutable", celRules(spec)["self == oldSelf"])
	// syncUID tells the items of a recreated sweep from those of the old one with the same name.
	assert.ElementsMatch(t, []string{"syncName", "syncUID", "pvcName", "pvcUID"}, spec.Required)

	status := root.Properties["status"]
	assert.ElementsMatch(t, []string{"state", "lastTransitionTime"}, status.Required)
	patch := status.Properties["nativePatch"]
	assert.Equal(t, []string{"resourceVersion"}, patch.Required)
	assert.Equal(t, ptr(3), patch.Properties["conflicts"].Maximum)
	assert.Equal(t, "date-time", patch.Properties["notBefore"].Format)
	assert.Contains(t, celRules(patch), "has(self.throttleAttempts) == has(self.notBefore)")
	require.NotNil(t, status.Properties["reason"].MaxLength)
	assert.EqualValues(t, 64, *status.Properties["reason"].MaxLength)
	require.NotNil(t, status.Properties["message"].MaxLength)
	assert.EqualValues(t, 1024, *status.Properties["message"].MaxLength)
	require.NotNil(t, status.Properties["guestPVCNamespace"].MaxLength)
	assert.EqualValues(t, 63, *status.Properties["guestPVCNamespace"].MaxLength)
	require.NotNil(t, status.Properties["guestPVCName"].MaxLength)
	assert.EqualValues(t, 253, *status.Properties["guestPVCName"].MaxLength)
}

func TestGuestSyncStatusSchema(t *testing.T) {
	root := rootSchema(loadItemCRD(t))
	spec := root.Properties["spec"]
	status := root.Properties["status"]
	guest := status.Properties["guest"]
	assert.ElementsMatch(t, []string{"phase", "lastTransitionTime"}, guest.Required)
	assert.NotContains(t, status.Required, "guest")
	assert.NotContains(t, status.Properties, "hintWrittenTime")
	assert.Contains(t, celRules(root), "self.status.state != 'AwaitingGuest' || (has(self.spec.targetVAC) && "+
		"size(self.spec.targetVAC) > 0 && has(self.spec.toStoragePolicyID) && size(self.spec.toStoragePolicyID) > 0)")
	assert.Equal(t, "date-time", status.Properties["guestRequestedTime"].Format)
	assert.Equal(t, "date-time", guest.Properties["lastTransitionTime"].Format)
	for _, field := range []apiextensionsv1.JSONSchemaProps{
		status.Properties["guestRequestedTime"], guest.Properties["lastTransitionTime"],
	} {
		assert.Regexp(t, field.Pattern, "2026-12-21T11:12:13Z")
		assert.NotRegexp(t, field.Pattern, "2026-12-21t11:12:13z")
		assert.NotRegexp(t, field.Pattern, "2026-12-21T11:12:13.777Z")
	}
	assert.Contains(t, celRules(guest), "self.lastTransitionTime > timestamp('0001-01-01T00:00:00Z')")
	assert.Contains(t, celRules(status),
		"!has(self.guestRequestedTime) || self.guestRequestedTime > timestamp('0001-01-01T00:00:00Z')")
	for _, check := range []struct {
		field apiextensionsv1.JSONSchemaProps
		min   int64
		max   int64
	}{
		{spec.Properties["guestPVCUID"], 1, 36},
		{guest.Properties["pvUID"], 1, 36},
		{guest.Properties["pvcResourceVersion"], 1, 64},
		{guest.Properties["previousVAC"], 0, 253},
		{guest.Properties["targetVAC"], 1, 253},
		{guest.Properties["targetVACUID"], 1, 36},
		{guest.Properties["reason"], 0, 64},
		{guest.Properties["message"], 0, 1024},
	} {
		require.NotNil(t, check.field.MaxLength)
		assert.Equal(t, check.max, *check.field.MaxLength)
		if check.min > 0 {
			require.NotNil(t, check.field.MinLength)
			assert.Equal(t, check.min, *check.field.MinLength)
		}
	}
}
