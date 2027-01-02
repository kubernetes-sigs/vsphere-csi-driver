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

package admissionhandler

import (
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	rbacv1 "k8s.io/api/rbac/v1"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/internal/policysynctest"
)

type policyManifest struct {
	config            admissionregistrationv1.ValidatingWebhookConfiguration
	mutation          admissionregistrationv1.MutatingWebhookConfiguration
	role              rbacv1.ClusterRole
	binding           rbacv1.ClusterRoleBinding
	admin             rbacv1.ClusterRole
	controllerRole    rbacv1.ClusterRole
	controllerBinding rbacv1.ClusterRoleBinding
	webhook           appsv1.Deployment
	controller        appsv1.Deployment
}

func readPolicyManifest(t *testing.T, manifest string) policyManifest {
	t.Helper()
	var m policyManifest
	objects := map[string]any{
		"ValidatingWebhookConfiguration/vmware-system-csi-validating-webhook-configuration": &m.config,
		"MutatingWebhookConfiguration/vmware-system-csi-mutating-webhook-configuration":     &m.mutation,
		"ClusterRole/vsphere-csi-webhook-cluster-role":                                      &m.role,
		"ClusterRoleBinding/vsphere-csi-webhook-cluster-role-binding":                       &m.binding,
		"ClusterRole/vsphere-admin-csi-role":                                                &m.admin,
		"ClusterRole/vsphere-csi-controller-role":                                           &m.controllerRole,
		"ClusterRoleBinding/vsphere-csi-controller-binding":                                 &m.controllerBinding,
		"Deployment/vsphere-csi-controller":                                                 &m.controller,
		"Deployment/vsphere-csi-webhook":                                                    &m.webhook,
	}
	policysynctest.Read(t, manifest, objects)
	return m
}

func checkPolicyBinding(t *testing.T, deployment appsv1.Deployment, binding rbacv1.ClusterRoleBinding, role string) {
	t.Helper()
	require.Equal(t, "vmware-system-csi", deployment.Namespace)
	pod := deployment.Spec.Template.Spec
	account := pod.ServiceAccountName
	if account == "" {
		//lint:ignore SA1019 The shipped manifests use the legacy serviceAccount field.
		account = pod.DeprecatedServiceAccount //nolint:staticcheck // SA1019
	}
	require.Equal(t, deployment.Name, account)
	require.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role}, binding.RoleRef)
	require.Equal(t, []rbacv1.Subject{{
		Kind: "ServiceAccount", Namespace: deployment.Namespace, Name: account,
	}}, binding.Subjects)
}

// Include additional grants and wildcards, which can silently widen an otherwise correct rule.
func checkPolicyGrants(t *testing.T, role rbacv1.ClusterRole, resource string, verbs ...string) {
	t.Helper()
	var granted []string
	for _, rule := range role.Rules {
		if !slices.Contains(rule.APIGroups, apis.GroupName) && !slices.Contains(rule.APIGroups, "*") {
			continue
		}
		for _, name := range rule.Resources {
			if name == resource || name == "*" || strings.HasPrefix(name, resource+"/") {
				require.Empty(t, rule.ResourceNames)
				granted = append(granted, rule.Verbs...)
			}
		}
	}
	require.ElementsMatch(t, verbs, granted, "%s on %s", role.Name, resource)
}

func TestPolicySyncAdmissionManifests(t *testing.T) {
	checked := 0
	for _, manifest := range supervisorManifests(t) {
		version := filepath.Base(filepath.Dir(manifest))
		minor, err := strconv.Atoi(strings.TrimPrefix(version, "1."))
		require.NoError(t, err, version)
		if minor < 34 {
			continue
		}
		checked++
		t.Run(version, func(t *testing.T) {
			m := readPolicyManifest(t, manifest)
			require.Len(t, m.config.Webhooks, 1)
			hook := m.config.Webhooks[0]
			require.Equal(t, "validation.csi.vsphere.vmware.com", hook.Name)
			require.Equal(t, &admissionregistrationv1.ServiceReference{
				Name: "vmware-system-csi-webhook-service", Namespace: "vmware-system-csi", Path: new(ValidationWebhookPath),
			}, hook.ClientConfig.Service)
			require.Equal(t, new(admissionregistrationv1.Fail), hook.FailurePolicy)
			require.Equal(t, new(admissionregistrationv1.SideEffectClassNone), hook.SideEffects)
			require.Equal(t, []string{"v1"}, hook.AdmissionReviewVersions)
			require.True(t, hook.MatchPolicy == nil || *hook.MatchPolicy == admissionregistrationv1.Equivalent)
			require.Nil(t, hook.NamespaceSelector)
			require.Nil(t, hook.ObjectSelector)
			require.Len(t, hook.MatchConditions, 1)
			require.Equal(t, "controller-item-updates", hook.MatchConditions[0].Name)
			want := "!(request.resource.group == 'cns.vmware.com' && " +
				"request.resource.resource == 'cnsvolumepolicysyncitems' && " +
				"request.userInfo.username == '" + policyController + "')"
			require.Equal(t, strings.Fields(want), strings.Fields(hook.MatchConditions[0].Expression))

			rule := func(group, version, resource string,
				ops ...admissionregistrationv1.OperationType) admissionregistrationv1.RuleWithOperations {
				return admissionregistrationv1.RuleWithOperations{
					Operations: ops,
					Rule: admissionregistrationv1.Rule{
						APIGroups: []string{group}, APIVersions: []string{version}, Resources: []string{resource},
						Scope: new(admissionregistrationv1.NamespacedScope),
					},
				}
			}
			require.ElementsMatch(t, []admissionregistrationv1.RuleWithOperations{
				rule("", "v1", "persistentvolumeclaims", "CREATE", "UPDATE", "DELETE"),
				rule("snapshot.storage.k8s.io", "v1", "volumesnapshots", "CREATE", "DELETE"),
				rule(apis.GroupName, apis.Version, "cnsfileaccessconfigs", "CREATE", "DELETE"),
				rule(apis.GroupName, apis.Version, apis.CnsVolumePolicySyncItemPlural, "UPDATE"),
			}, hook.Rules)
			checkPolicyBinding(t, m.webhook, m.binding, m.role.Name)
			checkPolicyBinding(t, m.controller, m.controllerBinding, m.controllerRole.Name)
			checkPolicyGrants(t, m.role, apis.CnsVolumePolicySyncPlural, "get")
			checkPolicyGrants(t, m.role, apis.CnsVolumePolicySyncItemPlural)
			checkPolicyGrants(t, m.admin, apis.CnsVolumePolicySyncItemPlural, "get", "list", "watch")
		})
	}
	require.Positive(t, checked, "no Supervisor manifests support policy sync")
}
