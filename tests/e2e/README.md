# Running e2e Tests

The section outlines how to setup the VCenter, Datastores and env variables for running e2e test on different cluster flavors

## Test suites

### Vanilla Cluster

Here are the detailed steps on how to run e2e tests on [Vanilla k8s](docs/vanilla_cluster_setup.md)

### Supervisor Cluster

Here are the detailed steps on how to run e2e tests on [Supervisor cluster](docs/supervisor_cluster_setup.md)

### Guest Cluster

Here are the detailed steps on how to run e2e tests on [Guest cluster](docs/guest_cluster_setup.md)

### Topology Aware Vanilla Cluster

Here are the detailed steps on how to run e2e tests on [Topology aware Vanilla k8s](docs/topology_aware_vanilla_setup.md)

### Multi-master k8s cluster

Here are the detailed steps on how to run e2e tests on [Multi master k8s cluster](docs/multimaster_cluster_setup.md)

### Linked clone full-clone fallback

Run the suite with the Ginkgo focus `Linked clone full-clone fallback` against both Supervisor and guest clusters.
Set `VOLUME_SNAPSHOT_CLASS_DELETE` to the configured snapshot class for the cluster under test.
Set `LINKED_CLONE_FALLBACK_STORAGE_CLASS` to an expandable StorageClass backed by a policy that permits full clones
and causes CNS to reject linked clones. Enable the Supervisor capability
`supports_cns_linked_clone_not_supported_fault` for the first run. The test provisions a fallback volume, expands it,
and provisions another fallback from a new snapshot of the expanded volume. For a second run, disable the capability and
set `LINKED_CLONE_FALLBACK_CAPABILITY_DISABLED=true`. The test checks the typed CNS rejection on the Supervisor PVC.

For the guest upgrade case, provision a fallback PVC with a pre-upgrade pvCSI that leaves
`linked-clone-source-uid` on the guest PV, then upgrade the guest without recreating the claim. Set
`LINKED_CLONE_FALLBACK_UPGRADE_NAMESPACE`, `LINKED_CLONE_FALLBACK_UPGRADE_PVC`, and
`LINKED_CLONE_FALLBACK_UPGRADE_SNAPSHOT` to the dedicated test namespace, PVC, and source snapshot. The test waits for
full sync, deletes the source snapshot, expands the PVC, and verifies admission for a linked clone from its new snapshot.
Run this case with the capability disabled to verify that prior fallback decisions survive disablement.

In FVT, also verify `CnsVolumeInfo.spec.isLinkedClone=false` where that resource is present. Restart the guest syncer
after backfill and verify that it does not re-add the old PV label. A source snapshot with another genuine linked
clone dependent should remain protected until that dependent is deleted.
