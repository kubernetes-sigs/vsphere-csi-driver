# Quota, snapshots and restore accounting

For each affected StoragePolicyUsage (SPU), record tenant, storage association, policy, resource kind, units and the writer of each status field. Separate transient Reserved from measured Used. Follow [policy quota reconciliation](../../../../../pkg/syncer/storage_policy_quota_reconciler.go), [snapshot reconciliation](../../../../../pkg/syncer/spu_snapshot_reconciler.go), operation records and [volume information](../../../../../pkg/internalapis/cnsvolumeinfo).

## Interrupt a reservation

- Reserve capacity, lose the reply to a successful write and retry after a second writer changes the object. Distinguish a definite conflict from ambiguous completion. Can the same attempt reserve or release twice? Check [relative update tests](../../../../../pkg/syncer/storagepolicyusage_update_test.go) and [prior-success handling](../../../../../pkg/syncer/quota_idempotency_test.go).
- Let full sync recompute usage between an event and its delayed callback. Change inventory before a conflict retry. A fresh resource version paired with an old sum can still publish stale capacity. Verify the retry re-evaluates the necessary inputs, keeps independent fields and schedules another pass for a concurrent change. See [regression tests](../../../../../pkg/syncer/spu_snapshot_regression_test.go).
- Track failed, retried, abandoned and completed requests through cleanup. Inspect both leaked reservations and a premature release that permits overcommit. Compare the actual writer's units with API quantities at rounding boundaries.

## Transfer a snapshot charge

CSI installs the [deleted-volume schema](../../../../../pkg/internalapis/cnsvolumeinfo/config/cns.vmware.com_cnsdeletedvolumeinfoes.yaml). Data Protection owns the objects. [CSI reads them](../../../../../pkg/syncer/spu_deleted_volume_info.go) when enabled. Trace the transition with a retained snapshot.

| Inventory | Question | Evidence |
| --- | --- | --- |
| Live CnsVolumeInfo and CnsDeletedVolumeInfo overlap | Which record wins for the same volume? What if the associations differ? | Count the volume once and check both old and new SPUs are revisited on a move. |
| Only the deleted record remains | Can startup or a failed inventory read publish a lower Used before the source is ready? | Check [activation](../../../../../pkg/syncer/spu_deleted_volume_info_activation.go), cache readiness and [restart tests](../../../../../pkg/syncer/spu_deleted_volume_info_test.go). |
| Restored PV is bound but the registration controller stops | Can [full sync](../../../../../pkg/syncer/fullsync_restore.go) complete the handoff using the restore stamp? | Follow the seed, a missing versus measured zero size, the first valid measurement and eventual removal of the old record. |
| Duplicate ID or malformed association | Which tenant or policy is uncertain? | Verify [scope tests](../../../../../pkg/syncer/spu_deleted_volume_info_scope_test.go), last trustworthy usage, unaffected tenants and recovery after correction or deletion. |

Replay in both event orders and repeat with a cold cache. Compare intermediate and settled totals. At scale, count full scans per event and look for an index keyed by the actual ownership boundary.
