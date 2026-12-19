## Design and run a test

Start with the requested user-visible outcome, the affected cluster and the build under test. If only a symptom is given, establish a healthy baseline and change one relevant variable. Check the local branch, commit, uncommitted changes and deployed revision separately. Derive missing procedures from the code, versioned manifests, API discovery and existing tests.

### Choose the smallest meaningful case

For each prerequisite decide whether it is already satisfied, needs setup, or must remain absent for this test. For example, a Guest PVC policy change needs the mutability gate pair, compatible SPBM placement, namespace quota, Guest class mappings and working resizers. Check release-specific VC prerequisites. Exercise the original PVC path and verify Guest, Supervisor and CNS results. Reserve the additional batch relocate gate for policy sync. A direct CNS change creates drift and is appropriate only for that separate scenario.

| Request | Action | Pass criteria |
| --- | --- | --- |
| Supervisor provisioning | Bind a fresh policy-backed PVC and use it from a test consumer | Correct backing volume and policy, successful I/O and verified release |
| Guest online filesystem expansion on block storage | Grow one mounted test claim | Both clusters and CNS converge, the filesystem grows and existing data survives |
| Reproduce a regression | Reproduce the same event ordering on the requested builds | Compare the failing invariant before and after the change under equivalent conditions |
| Admission or CRD | Exercise a valid case and an invalid case | Expected API response and persisted state, followed by controller effects when applicable |

State the setup, expected result, evidence, timeout and cleanup before execution. Include negative cases when the request depends on rejection or isolation. Keep the scope narrow. Run manual operations when a suite would change unrelated resources. Distinguish a missing prerequisite from a product failure.

### Repository and E2E tests

Use the requested checkout of `kubernetes-sigs/vsphere-csi-driver`. For development use a topic branch in a fork with the upstream repository as the comparison source. Follow `CONTRIBUTING.md` and the contributor agreement for submissions. No push or PR is required to test locally.

Check `tests/e2e/README.md` and the relevant `tests/e2e/docs` setup guide. Inspect the selected Ginkgo specs, suite hooks and teardown for shared changes. Confirm the exact matches with a focused Ginkgo dry run before executing. A zero-spec or entirely skipped run provides no passing evidence.

- Set `E2E_TEST_CONF_FILE` to an authorized private config. Use a dedicated `KUBECONFIG` with the verified current context and the correct `SVC_NAMESPACE`.
- Supervisor uses `CLUSTER_FLAVOR=WORKLOAD`. Guest uses `CLUSTER_FLAVOR=GUEST_CLUSTER` plus `SUPERVISOR_CLUSTER_KUBE_CONFIG` for the paired Supervisor. Verify any test-specific policies, quotas and additional namespaces.
- Use an explicit, narrow `GINKGO_FOCUS` and inspect `hack/run-e2e-test.sh` at the tested revision. The default can run destructive Vanilla specs. Avoid broad flavor-only matches. The wrapper can vendor modules and install tooling, so run it in a disposable checkout containing the intended changes.

```sh
GINKGO_FOCUS="${FOCUS:?select verified specs}" GINKGO_OPTS=--dry-run make test-e2e
```

After verifying selection and scope, repeat with the same focus and dry-run disabled. Confirm actual counts and assertions. For CI evidence distinguish WCP/Supervisor and VKS/Guest pre-check-in jobs and match the tested revision. A previous green job cannot establish behavior on the current image.
