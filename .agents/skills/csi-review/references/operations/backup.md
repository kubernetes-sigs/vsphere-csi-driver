# Backup and changed block tracking

Separate the change to disk configuration, the PVC's advertised state and what a backup client can actually read. Start at [Data Protection controllers](../../../../../pkg/syncer/dpoperator/controller), [CBT sync](../../../../../pkg/syncer/cbtsync.go) and [service registration](../../../../../pkg/csi/service/server.go). Check capability, namespace scope and deployed sidecars in both clusters.

## Prove eventual application

- Enable changed block tracking (CBT), let best-effort configuration at create or attach fail and suppress the next event. Identify which eligible volumes periodic reconciliation actually sees. Compare attached, detached, file, deleted and replaced claims. Check CNS state before trusting a label.
- Disable CBT while earlier work is blocked. Race periodic sync with two changes to one namespace, then fill the queue. Who cancels in-flight work? Can an old completion clear the new worker's entry or label? Inspect [cancellation and saturation tests](../../../../../pkg/syncer/cbtsync_test.go). Verify a later pass repairs a failed label patch without unnecessary disk changes.
- During service rollout, trace the [Supervisor export](../../../../../pkg/syncer/dpoperator/controller/snapshotmetadataservice) and [Guest consumer](../../../../../pkg/syncer/dpoperator/controller/snapshotmetadataservicegc). Test an endpoint change or service deletion while a backup is active. Identify which client refreshes configuration and how a caller learns that a stream is incomplete.

## Read through the end of the stream

Follow [Guest forwarding](../../../../../pkg/csi/service/wcpguest/controller_cbt.go) into [Supervisor queries](../../../../../pkg/csi/service/wcp/controller_cbt.go). Distinguish allocated extents from changes since a base. On the vSphere delta path the base identifier carries an opaque CBT change ID. The target uses snapshot translation. Test a client retaining the base change ID after the old snapshot is gone.

- Start mid-disk. Return a sparse first page, an empty page with progress and a final range at capacity. Verify offset units, monotonic progress, extent boundaries and total coverage. Follow the backend continuation offset even when a page contains few blocks. Check a repeated offset cannot loop indefinitely.
- Fail a send after several responses, then cancel the downstream client. Trace cancellation through the forwarding stream and backend query. A partial result presented as a clean end can compromise restore. Verify the caller receives the error and can resume without silent gaps.
- Saturate [session limits](../../../../../pkg/csi/service/cbt_limiter.go) in Guest and Supervisor separately. Check immediate rejection, slot and gauge release on every exit, independent RPCs and memory per active stream. Compare [server tests](../../../../../pkg/csi/service/server_cbt_limit_test.go) with the actual method registration.
