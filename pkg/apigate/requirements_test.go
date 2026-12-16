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
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const modulePath = "sigs.k8s.io/vsphere-csi-driver/v3/"

// API groups of the external packages, spelled out here on purpose: the test checks gvr.go against them.
const (
	testGroupCNSDP       = "cnsdp.vmware.com"
	testGroupFVS         = "fvs.vcf.broadcom.com"
	testGroupVMOperator  = "vmoperator.vmware.com"
	testGroupEncryption  = "encryption.vmware.com"
	testGroupClusterAPI  = "cluster.x-k8s.io"
	testGroupCertManager = "cert-manager.io"
	testGroupCBT         = "cbt.storage.k8s.io"
)

// exceptions lists every external resource the code uses that is deliberately not in Requirements. The
// value starts with the category, so a reader can tell "on purpose" apart from "forgotten":
//
//	supervisor-type: exists only with some Supervisor network providers; the using code handles a missing CRD.
//	capability:      registered only when a capability is on; the using code checks the capability first.
//	webhook-only:    used only by the webhook pod, which is not gated.
//	after-csi:       served by a package that is installed after CSI or needs CSI's CRDs to start, so
//	                 gating on it would deadlock; the using code waits for the version itself.
//	to-confirm:      not decided yet; see the review notes before promoting it to a requirement.
var exceptions = map[schema.GroupVersionResource]string{
	VirtualNetworksGVR:          "supervisor-type: NCP networking",
	NetworkInfosGVR:             "supervisor-type: NSX networking",
	NamespaceNetworkInfosGVR:    "supervisor-type: NSX networking",
	VPCNetworkConfigurationsGVR: "supervisor-type: NSX VPC networking",
	NetworkSettingsGVR:          "supervisor-type: VDS networking through net-operator",
	FileVolumesGVR:              "capability:VsanFileVolumeService",
	FileVolumeServicesGVR:       "capability:VsanFileVolumeService",
	NodeMappingsGVR:             "capability:PodVMV2Support",
	PodVMPlacementsGVR:          "capability:PodVMV2Support",
	ConfigExportsGVR:            "capability:core_addon_management",
	// mobility-operator crash-loops until the syncer has created CnsRegisterVolume, and is installed after CSI.
	VirtualMachineInfraMigrationsGVR: "after-csi: mobility-operator; the migration watcher waits for the version",
	VolumeMigrationsGVR:              "after-csi: mobility-operator; the migration watcher waits for the version",
	StoragePolicyChangesGVR: "after-csi: mobility-operator; " +
		"policy sync discovers the served version and skips if absent",
	// VKS (tkg) is installed after CSI on greenfield.
	ClustersV1beta2GVR: "after-csi: VKS; the namespace controller adds its Cluster watch once the kind is served",
}

// afterCSIGroups lists the API groups of packages that are installed after CSI or that need CSI's CRDs to
// start. Nothing from these groups may be required: CSI's controller would never become ready, so the
// package would never be installed or would never start.
var afterCSIGroups = map[string]string{
	groupMobility:       "mobility-operator watches CnsRegisterVolume, which the syncer creates after the gate",
	testGroupClusterAPI: "VKS is installed after CSI",
}

// externalImports maps the import path of every Go package that mirrors or imports an external CRD to the
// group version it speaks.
var externalImports = map[string]schema.GroupVersion{
	modulePath + "pkg/apis/cnsoperator/storagepolicy/v1alpha1": {Group: groupCNS, Version: "v1alpha1"},

	modulePath + "pkg/apis/cnsoperator/storagepolicy/v1alpha2": {Group: groupCNS, Version: "v1alpha2"},

	modulePath + "pkg/apis/cnsoperator/storagepolicy/v1alpha3": {Group: groupCNS, Version: "v1alpha3"},

	modulePath + "pkg/apis/cnsoperator/storagequotaperiodicsync/v1alpha1": {Group: groupCNS, Version: "v1alpha1"},

	modulePath + "pkg/apis/cbtconfig/v1alpha1": {Group: testGroupCNSDP, Version: "v1alpha1"},

	modulePath + "pkg/apis/filevolume/v1alpha1": {Group: testGroupFVS, Version: "v1alpha1"},

	"github.com/vmware-tanzu/vm-operator/api/v1alpha2": {Group: testGroupVMOperator, Version: "v1alpha2"},

	"github.com/vmware-tanzu/vm-operator/api/v1alpha5": {Group: testGroupVMOperator, Version: "v1alpha5"},

	"github.com/vmware-tanzu/vm-operator/api/v1alpha6": {Group: testGroupVMOperator, Version: "v1alpha6"},

	"github.com/vmware-tanzu/vm-operator/external/byok/api/v1alpha1": {Group: testGroupEncryption, Version: "v1alpha1"},

	"sigs.k8s.io/cluster-api/api/core/v1beta2": {Group: testGroupClusterAPI, Version: "v1beta2"},

	"github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1": {Group: testGroupCertManager, Version: "v1"},

	"github.com/kubernetes-csi/external-snapshot-metadata/client/apis/snapshotmetadataservice/v1beta1": {

		Group: testGroupCBT, Version: "v1beta1"},
}

// notAnExternalCRD lists version-like import prefixes that are known not to name an external CRD: core
// Kubernetes APIs, the snapshot CRDs, the Capabilities CR, and packages without CRDs.
var notAnExternalCRD = []string{
	"math/rand/",
	"k8s.io/",
	"sigs.k8s.io/controller-runtime",
	"github.com/kubernetes-csi/external-snapshotter/",
	"github.com/cert-manager/cert-manager/pkg/apis/meta/",
	"github.com/evanphx/json-patch/",
	"gomodules.xyz/jsonpatch/",
	"github.com/agiledragon/gomonkey/",
	"github.com/onsi/",
	"github.com/prometheus/",
	"github.com/go-logr/",
	"github.com/vmware/govmomi",
	modulePath + "pkg/apis/wcpcapabilities/",
}

// csiOwnedPrefixes lists the directories of CRDs that the driver itself creates and owns.
var csiOwnedPrefixes = []string{
	modulePath + "pkg/apis/cnsoperator/",
	modulePath + "pkg/apis/migration/",
	modulePath + "pkg/apis/storagepool/",
	modulePath + "pkg/internalapis/",
}

var versionedImport = regexp.MustCompile(`/v[0-9]+((alpha|beta)[0-9]+)?$`)

// sourceFiles returns the non-test Go files under pkg/ and cmd/, other than this package.
func sourceFiles(t *testing.T) []string {
	t.Helper()
	var files []string
	for _, root := range []string{"..", filepath.Join("..", "..", "cmd")} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() && (d.Name() == "apigate" || d.Name() == "testdata") {
				return filepath.SkipDir
			}
			if !d.IsDir() && strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walking %s: %v", root, err)
		}
	}
	if len(files) == 0 {
		t.Fatal("found no source files; the test is running from the wrong directory")
	}
	return files
}

func parseFile(t *testing.T, path string, mode parser.Mode) *ast.File {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, mode)
	if err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	return f
}

// coveredGroupVersions returns every group version that has a requirement or an exception.
func coveredGroupVersions() map[schema.GroupVersion]bool {
	covered := map[schema.GroupVersion]bool{}
	for _, r := range Requirements {
		covered[r.GVR.GroupVersion()] = true
	}
	for gvr := range exceptions {
		covered[gvr.GroupVersion()] = true
	}
	return covered
}

func hasPrefixIn(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

// TestImportedAPIVersionsAreClassified fails when the code imports an API version package that is neither
// required nor listed as an exception, so a new dependency cannot slip in without being classified.
func TestImportedAPIVersionsAreClassified(t *testing.T) {
	covered := coveredGroupVersions()
	problems := map[string]string{}
	for _, file := range sourceFiles(t) {
		for _, imp := range parseFile(t, file, parser.ImportsOnly).Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil || !versionedImport.MatchString(path) {
				continue
			}
			if gv, ok := externalImports[path]; ok {
				if !covered[gv] {
					problems[path] = "imports " + gv.String() + ", which is in neither Requirements nor exceptions"
				}
				continue
			}
			if hasPrefixIn(path, notAnExternalCRD) || hasPrefixIn(path, csiOwnedPrefixes) {
				continue
			}
			problems[path] = "classify this import: add it to externalImports, notAnExternalCRD or csiOwnedPrefixes"
		}
	}
	for path, problem := range problems {
		t.Errorf("%s: %s", path, problem)
	}
}

// TestNoExternalGroupVersionLiterals fails when code outside this package spells out an external group in a
// GroupVersionResource or GroupVersionKind literal instead of using a variable from gvr.go.
func TestNoExternalGroupVersionLiterals(t *testing.T) {
	allowedGroups := map[string]bool{"": true, groupCNS: true}
	for _, file := range sourceFiles(t) {
		ast.Inspect(parseFile(t, file, 0), func(n ast.Node) bool {
			lit, ok := n.(*ast.CompositeLit)
			if !ok {
				return true
			}
			sel, ok := lit.Type.(*ast.SelectorExpr)
			if !ok || (sel.Sel.Name != "GroupVersionResource" && sel.Sel.Name != "GroupVersionKind") {
				return true
			}
			for _, elt := range lit.Elts {
				kv, ok := elt.(*ast.KeyValueExpr)
				if !ok || kv.Key.(*ast.Ident).Name != "Group" {
					continue
				}
				if basic, ok := kv.Value.(*ast.BasicLit); ok {
					group, _ := strconv.Unquote(basic.Value)
					if !allowedGroups[group] {
						t.Errorf("%s: %s literal for group %q; declare it in pkg/apigate/gvr.go",
							file, sel.Sel.Name, group)
					}
				}
			}
			return true
		})
	}
}

// identNames returns the names of the identifiers used as the first element of each entry of a slice literal
// or as the keys of a map literal, inside the first composite literal assigned to the named variable.
func identNames(t *testing.T, path, varName string) map[string]bool {
	t.Helper()
	names := map[string]bool{}
	for _, decl := range parseFile(t, path, 0).Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok || len(vs.Names) != 1 || vs.Names[0].Name != varName || len(vs.Values) != 1 {
				continue
			}
			for _, elt := range vs.Values[0].(*ast.CompositeLit).Elts {
				switch e := elt.(type) {
				case *ast.KeyValueExpr:
					if id, ok := e.Key.(*ast.Ident); ok {
						names[id.Name] = true
					}
				case *ast.CompositeLit:
					if id, ok := e.Elts[0].(*ast.Ident); ok {
						names[id.Name] = true
					}
				}
			}
		}
	}
	if len(names) == 0 {
		t.Fatalf("found no entries for %s in %s", varName, path)
	}
	return names
}

// TestEveryGVRVariableIsAccountedFor fails when gvr.go declares a GroupVersionResource variable that is in
// neither Requirements nor exceptions.
func TestEveryGVRVariableIsAccountedFor(t *testing.T) {
	declared := map[string]bool{}
	for _, decl := range parseFile(t, "gvr.go", 0).Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			for _, id := range spec.(*ast.ValueSpec).Names {
				if strings.HasSuffix(id.Name, "GVR") {
					declared[id.Name] = true
				}
			}
		}
	}

	accounted := identNames(t, "requirements.go", "Requirements")
	for name := range identNames(t, "requirements_test.go", "exceptions") {
		if accounted[name] {
			t.Errorf("%s is both a requirement and an exception", name)
		}
		accounted[name] = true
	}

	var missing []string
	for name := range declared {
		if !accounted[name] {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("not in Requirements or exceptions: %s", strings.Join(missing, ", "))
	}
	for name := range accounted {
		if !declared[name] {
			t.Errorf("%s is listed but not declared in gvr.go", name)
		}
	}
}

// TestExceptionsHaveAKnownCategory keeps the exception reasons in the documented format.
func TestExceptionsHaveAKnownCategory(t *testing.T) {
	for gvr, reason := range exceptions {
		if !hasPrefixIn(reason, []string{"supervisor-type:", "capability:", "webhook-only:", "after-csi:",
			"to-confirm:"}) {
			t.Errorf("%v: reason %q does not start with a known category", gvr, reason)
		}
	}
}

// TestRequirementsHaveReasons keeps every requirement explained in logs and Events.
func TestRequirementsHaveReasons(t *testing.T) {
	seen := map[schema.GroupVersionResource]bool{}
	for _, r := range Requirements {
		if r.Reason == "" {
			t.Errorf("%v has no reason", r.GVR)
		}
		if seen[r.GVR] {
			t.Errorf("%v is listed twice", r.GVR)
		}
		seen[r.GVR] = true
	}
}

// TestNoRequirementOnAPackageInstalledAfterCSI keeps the gate free of wait cycles: a requirement on a package
// that can only become ready after CSI blocks the CSI package forever (spec section 3.3).
func TestNoRequirementOnAPackageInstalledAfterCSI(t *testing.T) {
	for _, r := range Requirements {
		if why, ok := afterCSIGroups[r.GVR.Group]; ok {
			t.Errorf("%v is required, but %s", r.GVR, why)
		}
	}
	for gvr, reason := range exceptions {
		if _, ok := afterCSIGroups[gvr.Group]; ok && !strings.HasPrefix(reason, "after-csi:") {
			t.Errorf("%v: reason %q should use the after-csi category", gvr, reason)
		}
	}
}
