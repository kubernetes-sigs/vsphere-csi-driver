## Build and deploy a CSI image

### Identify the build

The Supervisor package combines the driver, syncer, sidecars and manifests. The upstream repository flows through a mirror, packaging and CSI aggregation into the vCenter build. A single test image leaves bundled RBAC, CRDs and sidecars unchanged. Compare them with the revision under test and identify any reconciler that owns the Deployment.

- Use `make driver-image` for CSI driver RPCs and node code, or `make syncer-image` for metadata sync and CNS operator changes. Check the actual workload and mode for admission webhooks. A controller update alone cannot test node code.
- Match OS and architecture to the eligible nodes. Inspect the local image and tag it uniquely for the component, revision and run. Record any local changes that distinguish this image from the commit.
- For the controller, verify `CSI_NS`, `DEPLOY` and `CONTAINER`. Common values are `vmware-system-csi`, `vsphere-csi-controller` and `vsphere-syncer` or `vsphere-csi-controller`. For Guest, inspect the Guest namespace and eligible nodes separately.

### Choose distribution

Prefer an authorized Artifactory path when the nodes can pull the image. See `--manual artifactory`. Otherwise use an approved node import. If the method would expand the authorized changes, request that change first. Avoid single-node placement for availability, failover or scheduling tests.

Before any change, record the Deployment UID, ownership, replica count, update strategy, selectors, affinity, target image, pull policy, ready pods and their running image IDs. Save only the necessary fields in private run storage. Capture startup logs. Plan restoration even if setup fails.

```sh
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" get deployment "$DEPLOY" -o json |
  jq '{uid:.metadata.uid, replicas:.spec.replicas, strategy:.spec.strategy,
       placement:(.spec.template.spec | {nodeSelector,affinity}),
       images:[.spec.template.spec.containers[] | {name,image,imagePullPolicy}]}'
```

### Local import and temporary placement

1. Prefer importing on all eligible nodes when permitted. For one Supervisor control-plane VM, choose an eligible host and read its `kubernetes.io/hostname` label. Check existing placement constraints. The pod left after scale-down may be on another node.
2. Before scaling, save the image using `docker save -o "$ARCHIVE" "$IMAGE"`. Use the authorized lab transfer method to put the archive at a unique private path on the chosen node(s). Run `ctr --namespace k8s.io images import "$ARCHIVE"` and `crictl images` there. Match the runtime reference and platform. A Supervisor import does not reach Guest nodes.
3. Confirm the replacement pod can start with **all** its images, including sidecars. Check original images on potential recovery hosts. For a local-only import, a forced registry pull can prevent startup. Use a reachable registry or obtain authorization for a temporary pull-policy change and record it for rollback.
4. For a single-node rollout, check downtime tolerance. A strategy with `maxUnavailable: 1` and `maxSurge: 0` can leave zero available controllers. When authorized, scale to one using `kubectl scale` with the verified context, namespace and `--current-replicas` precondition. Wait for one Ready, non-terminating controller pod. Combine placement and image in the same patch.

### Roll out and verify

Use `kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" get deployment "$DEPLOY" -o json` for fresh input. Generate a temporary local script to build a strategic merge patch in a new private `PATCH_FILE`.

1. Require an `apps/v1` Deployment with the expected name, namespace and baseline UID, a nonempty resource version and no deletion timestamp. Find exactly one `CONTAINER` in `spec.template.spec.containers` with the baseline image. Require nonempty image references without whitespace. Emit no patch if any check fails.
2. Include the UID and current `resourceVersion` in patch metadata. Under `spec.template.spec.containers` include only the target's name and new image. Preserve sidecars, pull policy, affinity and unrelated selectors.
3. Omit placement for registry or all-node distribution and when placement is already guaranteed. For one-node placement require exactly one replica and no existing `kubernetes.io/hostname` selector. Add only that key under `spec.template.spec.nodeSelector` with the verified hostname label. Record whether this run added it.
4. Preview the patch command below with `--dry-run=server -o json` first. Compare changed fields privately and confirm authorization before applying. Stop on error. On a conflict recheck ownership and state and regenerate the patch if still appropriate.

```sh
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" patch deployment "$DEPLOY" \
  --type=strategic --patch-file "$PATCH_FILE"
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" rollout status \
  "deployment/$DEPLOY" --timeout=5m
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" get pods -o wide
```

Check each replacement pod's node, Ready state, container image ID and build revision in startup logs when available. Resolve multi-platform manifest digests to the node's platform before comparing. Confirm the intended container handled the operation. A tag or successful patch alone is insufficient.

### Restore after success or interruption

Re-read the live object and compare it to the baseline and this run's changes. If the UID or ownership changed, resolve the conflict before writing. Skip steps that never took effect. For a deployed image, regenerate the patch against fresh state with the images reversed. Remove a hostname selector **only if this run added it**, the live value still matches and exactly one replica remains. Set that key to JSON `null` in the patch. Resolve any conflict before restoring placement. Restore any changed pull policy. Preserve the original selectors and affinity.

For a scaled-down controller, restore scheduling and confirm one healthy original pod **before** increasing replicas. Supervisor manifests can require replicas on different hosts. Verify replica count, placement, images and rollout health against the baseline. Remove run-owned archives and temporary patches. Leave shared images and tags intact.
