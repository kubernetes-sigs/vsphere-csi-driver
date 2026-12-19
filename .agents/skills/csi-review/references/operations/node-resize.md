# Node lifecycle, resize and observed capacity

Trace kubelet calls through the [node service](../../../../../pkg/csi/service/node.go), [Linux](../../../../../pkg/csi/service/osutils/linux_os_utils.go), [Windows](../../../../../pkg/csi/service/osutils/windows_os_utils.go) or [NFS path](../../../../../pkg/csi/service/nfsnode.go). Identify the OS, raw device or filesystem, shared staging path, per-pod target and permitted access mode before applying a rule.

## Follow one device through two consumers

- **Stage.** Compare the requested disk identity with the discovered device, existing format, mount source and flags. Reuse a path for another device after detach. A failed format probe cannot prove a blank disk. Test an existing filesystem and a probe error with zero formatting calls. Verify format options against the actual node kernel, bundled tools and later remount environment.
- **Publish.** Mount two targets from one stage. Retry with a different read-only flag or a bind mount at the expected path. Determine whether the helper resolves the underlying device and effective options. Verify that a successful retry exposes the right data with the requested access.
- **Unpublish and unstage.** Lose a response while the OS operation continues. Retry with a missing path, stacked mounts, another pod still consuming the device or a failed mount-table read. Check remaining references before removing a path or detaching. Compare [OS tests](../../../../../pkg/csi/service/osutils/linux_os_utils_test.go) with [node tests](../../../../../pkg/csi/service/node_test.go). A mock returning success cannot establish the final mount table.

## Measure expansion at each boundary

Follow the resizer, ControllerExpandVolume, Supervisor PVC when applicable, [Guest resize reconciliation](../../../../../pkg/syncer/resize_reconciler.go), PV and PVC capacities, device rescan, NodeExpandVolume and filesystem. Identify which layer declares node expansion necessary.

- Grow twice before the first update settles. Let the device reach the new size but fail filesystem growth. Retry with the same request. Does an early return based on backend or block size leave the filesystem small? Compare bytes, rounded units, reported capacity and a pod-visible measurement. Exercise a staging path distinct from the publish path.
- For raw block, verify size discovery without filesystem operations. For a file service, confirm where expansion is supported and what capacity the client can observe. Avoid transferring block assumptions to network mounts.
- Race the resize status write against an unrelated condition. Verify the right pending condition clears, foreign conditions survive and NodeGetVolumeStats reports meaningful units and availability. Separate proof of safe repetition from proof of usable additional space.
