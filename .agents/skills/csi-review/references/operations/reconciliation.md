# Event handlers, full sync and repair

Compare [metadata events](../../../../../pkg/syncer/metadatasyncer.go) with [full sync](../../../../../pkg/syncer/fullsync.go), and [Guest events](../../../../../pkg/syncer/pvcsi_metadatasyncer.go) with [Guest full sync](../../../../../pkg/syncer/pvcsi_fullsync.go). For Guest, follow the Supervisor [metadata controller](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumemetadata) to CNS. Identify which fields each actor owns and which source can rebuild them.

## Replay one missed event

1. Bind a claim, suppress an update and let periodic repair observe the objects at different times. Include Pod references, Retain, migration, a disabled gate and a foreign cluster sharing a vCenter when relevant. Confirm the changed field triggers comparison and that the write survives API serialization.
2. Interrupt one list or backend query after a successful page. Identify the scope of the missing data. Before accepting deletion, establish authoritative absence, ownership, any multi-pass guard and how candidates are reset. A second pass over the same incomplete source adds little evidence.
3. Deliver a delayed old event after repair, then recreate the object under the same name. Check binding and UID at consumption. Observe the persisted result, next full sync and exact count of writes. Repeated mutation after convergence can expose nil versus empty normalization or writer disagreement.

## Follow the write beyond its return

- Compare full Update, merge patch and status writes. Trace original, desired and returned objects, including aliases to cached data. Race a concurrent finalizer, label or spec edit. A new resource version belongs with the state it describes. Check what a later full update sends after a successful status patch.
- Enumerate handlers, resync, delayed queues and watch predicates. Start the observer after objects exist, expire a watch, and delete during a relist. The [Kubernetes list and watch contract](https://kubernetes.io/docs/reference/using-api/api-concepts/) permits expired history. Verify which recovery client-go already performs before asking the driver to duplicate it.
- Race [affinity repair](../../../../../pkg/syncer/fullsync_affinity.go) with unregister. Follow the lock key across both paths. Hold a waiter while the owner exits and a third writer arrives. Can removing the map entry split one key across two locks? Inspect [lock tests](../../../../../pkg/syncer/volume_operations_lock_test.go). A process-local guard cannot cover another replica.
- For [Guest health propagation](../../../../../pkg/syncer/volume_health_reconciler.go) replace one of several PVs mapped to a handle. Deliver a duplicate add and an old delete. Verify all current consumers receive recovery, removed bindings stop receiving updates, and readers cannot mutate an index snapshot. Count lists per event and check [index tests](../../../../../pkg/syncer/volume_health_reconciler_pvlist_test.go).
