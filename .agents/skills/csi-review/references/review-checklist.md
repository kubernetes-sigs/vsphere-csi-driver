# Common CSI review checklist

Use the [operation index](component-interactions.md) to select deeper checks. Keep a short working record per operation. Capture the invariant, sequence, observable effect, strongest guard and verdict. Review each applicable angle without printing the checklist.

## Prove reachability and correctness

- **Deployment.** Which driver flavor, backing, binding mode, OS, access mode, gate, API version and installed sidecar reach the change? Compare advertised capabilities with RPCs. Discard impossible combinations. Trace shared helpers across flavors.
- **Identity.** Follow the same object through translation. Try claim recreation, another namespace or vCenter, case differences and a reused name. Check the UID, binding, cluster and backend before writes. Preserve opaque handles.
- **Representation.** Vary absent, explicit false, null, empty, duplicate and maximum values. Exercise typed round trips, zero capacity, one byte over an allocation unit, overflow and malformed IDs. Compare serialization with the installed schema and downstream field limits.
- **Success.** Compare intent, actual backend decision, durable record, response and next user action. Include fallback, partial success and asynchronous acceptance. Check that a retry with changed parameters refers to the intended operation.

## Challenge ordering and recovery

- **Write boundaries.** Stop before submission, after acceptance, after completion and after persistence but before reply. Lose the process between steps. Identify who can find, resume or compensate each operation. Compare definitive rejection, unknown outcome and confirmed absence.
- **Concurrent writers.** Pause between validation and commit. Change generation, UID or leader. Check synchronization across callbacks, aliases and returned maps. Trace cross-process preconditions beyond a worker queue or local lock. A fresh read alone cannot serialize writes.
- **Conflict and replay.** Re-read and recompute after a definite conflict. Lose the reply to a successful relative change before forcing a conflict. Find proof it landed before allowing another increment or external effect.
- **Progress.** Trace the actual fault type and wrapping through CSI status to the deployed retrier. Identify the next enqueue source, delay, deadline and terminal condition. Try a filtered status change, missed event, delayed retry after success and periodic sweep during backoff.
- **Observation.** Separate a synced cache from a current read, unsupported API from absence and partial list from complete inventory. Replay a stale Add after Delete. Run another reconciliation after events settle and verify convergence without redundant writes.
- **Cleanup.** Delete a parent, namespace, VM or dependency mid-operation. Check finalizer timing, reclaim policy and survivors after partial failure. Repeat with the object already gone. Prove who can safely remove protection and who repairs abandoned work.
- **Lifetime.** Draw lock order including nested reads, queued writers, callbacks, channel sends and RPCs. Cancel during initialization, reload or leadership loss. Account for timers, watchers, workers, subscriptions and one-time initialization after retry.

## Estimate cost and compatibility

- Compare calls, objects scanned, bytes retained and waiting time before and after at the same scale. A full scan of N volumes for each of N events still visits N² objects with a local cache. Label estimates. Identify what bounds retries, pages, burst concurrency and work per replica.
- Block one remote call and follow an unrelated key. Check shared lock hold time, queue delay, throttling and cancellation inside waits. Grow and delete tenants repeatedly. Count retained keys, connections, metric labels and idle workers. Verify cache eviction and partial batch results.
- Try old and new binaries, schemas, roles and gates in their supported rollout order. Verify the real actor, resource, subresource and verb. Follow defaults, immutable fields, webhook selection, disabled features with existing objects and downgrade behavior.

## Decide whether evidence supports a finding

- Compare the same input and ordering at base and head. Which changed line alters the outcome? Show the realistic caller, effect and why the strongest existing guard fails. Check whether an intentional tradeoff or a later writer already covers it.
- Verify tests reach the changed branch and read back the exact persisted or mounted result. Inspect discovery, CI selection, revision and cleanup. Separate cached and live readers in tests. A fake client may bypass admission, conflict behavior and schema defaults. A passing Go race check cannot prove distributed ordering.
- Confirm operator-visible conditions, transition times, reasons, logs and metrics distinguish pending, partial and terminal outcomes without exposing sensitive values. Identify any missing paired-cluster, backend or upgrade observation. State the most useful next test.
