# vSphere CSI review checklist

Use this with the [interaction map](component-interactions.md). Start from the user operation, then search for every reader and writer of the changed identifier, field or helper. Include tests, manifests and the cleanup path. Each row asks for a concrete failure and a check that could rule it out. The [cases](historical-cases.md) show how to use the checks. A prompt becomes a finding only after the trigger and consequence are established.

For each applicable section, keep notes in this form.

| Operation and invariant | Trigger and event order | User-visible result | Guard or evidence at head | Verdict or test still needed |
| --- | --- | --- | --- | --- |
| One active policy sweep | A starts, cache still shows Pending, B sorts earlier on a timestamp tie | Overlapping modifications | Live arbitration read plus serialized worker, check leadership scope | Simulate lag independently of the live reader |

## 1. Scope and correctness

| Check | Try to break it | Evidence to seek |
| --- | --- | --- |
| Which combinations execute this branch? | Vary Vanilla, Supervisor and Guest, block vs file, raw vs filesystem, static vs dynamic, access mode, OS, single vs multi-vCenter. | Match each advertised capability to the actual handler. Follow controller selection, sidecar flags and feature gates. Discard combinations that cannot reach the diff. |
| Does success mean the intended state exists? | Force backend fallback, asynchronous acceptance or partial success. Retry the original request, then expand or delete its dependency. | Compare request, persisted decision, task result, response and later readers. See [clone fallback](historical-cases.md#clone-fallback). |
| Is the ID meaningful in this cluster? | Replace a claim at the same name, mix UUID case or use two namespaces and two vCenters. | Recheck UID, binding, cluster and backend at each write. Normalize only IDs whose contract permits it. Preserve opaque handles. |
| What does absence prove? | Compare NotFound, forbidden, unsupported API, stale cache, incomplete page, timeout and an empty successful response. | Find the authoritative read and distinguish an unknown outcome from a confirmed negative before destructive cleanup. |
| Are boundaries closed? | Try nil optional fields, empty maps, zero capacity, maximum requested size, one byte over an allocation unit, duplicate IDs and malformed handles. | Follow conversion, rounding, overflow, policy limits, map initialization, slice indexing and returned capacity through both ends. |
| Do placement and topology agree? | Compare Immediate with WaitForFirstConsumer. Mix preferred and requisite zones, unschedulable hosts, incompatible storage policy, stale tags, source-local clone and a partially unavailable VC. | Trace candidate intersection, fallback, chosen datastore, PV affinity and node accessibility. Show a schedulable destination or an appropriate retry. |

## 2. Concurrent access and controller lifecycle

| Check | Try to break it | Evidence to seek |
| --- | --- | --- |
| Does synchronization protect the entire decision? | Pause after check, change the generation, then publish the old result. Read a returned map or slice while another handler mutates it. | Match lock ownership on every access, including struct copies and callbacks. Verify deep copies, atomic snapshots or validation at commit. |
| Can reload split a session? | Disconnect between Connect and a field reread, reconnect during retry or invalidate between validation and marking trusted. | Follow the returned client pair, identity and synchronization through retry. See [client lifetime](historical-cases.md#client-lifetime). |
| Can work wait on itself? | Queue an exclusive waiter while a shared holder reacquires a lock. Stall an RPC or consumer while holding a lock needed by recovery. | Draw lock order including hooks, channels and remote calls. Force overlap with barriers and assert progress for an unrelated key. |
| Is startup ordered? | Enable a gate between CRD installation and registration. Start with a missing dependency, then make it available. | Trace the first read, shared decision, discovery, cache start, readiness barrier and late enablement. Check for circular waits with later-installed addons. |
| Is a read fresh enough? | Deliver a delayed Add after Delete, or start the next reconcile immediately after a write. | Initial sync covers startup. Check live reads, resource versions and conflict handling for decisions requiring newer state. A live read alone cannot serialize independent writers. |
| Who owns each background task? | Timeout during initialization, retry, lose leadership, cancel with a blocked send or close twice. | Count informers, factories, timers, workers and registrations after each step. Check stop context, one-time initialization failures, joins and channel ownership. |
| Can another process perform the same step? | Race RPC, webhook, full sync and controller, then fail over mid-write. | A queue serializes only its own keys. Identify cross-process guards, durable operation keys, leader scope and API preconditions. |

## 3. Retry, deletion and convergence

| Check | Try to break it | Evidence to seek |
| --- | --- | --- |
| Which step survives a crash? | Stop before submission, after backend acceptance, after completion and after persistence but before the reply. | For each gap identify a durable lookup, a safe replay or compensating action and an owner. Repeat with process memory empty. |
| Is a fault classified by a stable signal? | Change the message text, wrap the error, or inject a real backend fault with a different envelope than a hand-built mock. | Compare type, cause, fault code and API version. Check the handler still reaches the intended fallback and does not mask other failures. |
| Who retries the exact error? | Return a final error after binding, lose the response or let a delayed requeue fire after success. | Trace wrapped faults to gRPC status, the deployed sidecar's classification, reconciliation backoff, budget and cleanup. Inspect the actual dependency version. |
| Is a conflict retry still valid? | Introduce a concurrent edit, deletion or replacement between Get and Update. | On a definite conflict, re-fetch and recompute while preserving unrelated fields. After an ambiguous write, establish whether a relative change already landed before repeating it. Check [quota patch tests](../../../../pkg/syncer/storagepolicyusage_update_test.go). |
| Can progress resume? | Remove the only watch event, leave an object unchanged on a dependency failure, restart with existing objects or race a periodic resync. | Name the next enqueue source and when it occurs. Check predicates, tombstones, resync bypassing backoff and terminal-state guards. |
| Does deletion converge safely? | Delete parent, namespace, child or VM during a task. Repeat Delete after the backing object disappears. | Check finalizer installation before side effects, removal after confirmed cleanup, reclaim policy, orphan repair and what remains reachable. |
| Is capacity counted exactly once? | Let a reservation race periodic recalculation, lose an in-flight child or deliver the same completion twice. | Reconcile reserved vs used, survivors and unknown outcomes. Assert progress without exceeding concurrency or quota. See [batch accounting](historical-cases.md#batch-accounting). |
| Can reconciliation undo the fix? | Run an old add handler after full sync, or two full syncs after all watches settle. | Find every reconstructing writer. Assert stable state, no additional writes and preservation of metadata owned elsewhere. |

## 4. Scale and performance

For a hot path write down object count N, events E, workers W, retries R, page size, call latency and throttling. Compare before and after at the same scale. Use bounds or labeled estimates when measurements are unavailable.

| Check | Try to break it | Evidence to seek |
| --- | --- | --- |
| What multiplies with inventory? | Trigger E PVC events, each listing N PVs. A relist with E near N can visit roughly N² items even with a local cache. | Count API requests separately from objects decoded or scanned. Check indexes, selectors, deduplication, batch limits, pagination and missed final pages. |
| Where is the serial bottleneck? | Block a vCenter request while unrelated tasks register. Compare independent and same-key requests. | Measure lock hold time, RPCs under lock, worker saturation and queue delay. More workers cannot bypass a global lock. |
| Who pays for the cache? | Grow namespaces and volumes independently. Recreate namespaces, miss a delete or reload configuration. | Compare retained keys per process with saved List calls. Check stale entry eviction and the behavior before a cold index fills. |
| What bounds fan-out? | Start many clusters, reconnect sessions or expire watches together. Let the backend slow down. | Count clients, connections, outstanding tasks, goroutines and request rate across replicas. Check concurrency caps, jitter, backpressure, shared builds and shutdown. |
| What grows after churn? | Run create/delete cycles, abandon waiters and repeatedly time out a scan. | Track retained map keys, watches, buffer sizes, task subscriptions, metric label cardinality and cleanup on all exits. |
| Does the deadline cover all waiting? | Block acquisition before an RPC, exhaust a parent deadline, or time out a mount while the OS operation continues. | Trace context into each wait and remote call. Confirm cancellation affects the underlying operation before releasing its exclusion or reporting final failure. |
| Does optimization change correctness? | Share one result across unlike requests, use stale negative cache entries or drop failed items from a batch. | Check cache key scope, invalidation, partial-result mapping, ordering and per-item retries. Compare measured improvement against the consistency cost. |

## 5. API, compatibility and deployment

| Check | Try to break it | Evidence to seek |
| --- | --- | --- |
| Can the API read its own output? | Omit a field, then send false, null, empty list, invalid JSON type, bad timestamp and a maximum-length name. Perform a typed metadata-only update. | Trace Go tags, custom decoding, defaults, CEL, status schema and downstream labels. Include old objects. See [API round trip](historical-cases.md#api-round-trip). |
| Which actor can make each transition? | Compare ordinary updates, status-only changes, deletion and an unrelated edit carrying unchanged reserved fields. | Verify webhook matching, service account, resource, subresource, namespace and verb against the installed manifests. Include legitimate sidecar and restore workflows. |
| Does the intermediate rollout work? | New Supervisor with old Guest, old CRD with new controller, downgraded sidecar, disabled feature after success, partially upgraded VCs. | Check minimum versions, capability scope, migration, backfill, durable decisions, and readiness of every PR in a series. |
| Can the old and new controller overlap? | Perform a rolling restart while two binaries use different representations or capabilities. Upgrade vCenter ahead of its hosts. | Verify leader leases, rollout order, conversion, API versions per resource and what remains usable on the oldest host. |
| Is the change shipped everywhere needed? | Compare checked-in definitions with rendered manifests and installed resources. | Check generated code, RBAC across supported versions, images, flags, environment, API registration, dependency modules, documentation and release notes. |

## 6. Evidence, operability and maintenance

| Check | Try to break it | Evidence to seek |
| --- | --- | --- |
| Will an operator see the actual outcome? | Handle a fault successfully after a lower layer logs an error, or return success with stale status. | Check status conditions and transition times, event reasons, log levels, metrics and correlation across retries. Keep sensitive values out of output. |
| Can the test expose the bug? | Let a fake immediately reflect writes, ignore schema checks or return identical client pointers. | Model separate live and cached readers, distinct identities, conflicts and lost responses. Use real API or integration evidence for defaulting, RBAC and sidecars. |
| Is the assertion strong enough? | Return a wrong nonempty ID, skip the tested path, finish before the next sync or leave old resources behind. | Assert exact identity and side effects, including absence after a witnessed cycle. Confirm test discovery, CI package selection, tested SHA and cleanup after failure. |
| Could future changes silently diverge? | Search for copied predicates, obsolete comments, repeated defaults or a new helper hiding I/O. | Compare callers and behavior across flavors. Request unification only where contracts match. Keep style suggestions separate from correctness. |

For local Go checks select a package and test, for example `make unit PKGS_WITH_TESTS=./pkg/syncer TEST_FLAGS='-v -count=1 -run TestUpdateStoragePolicyUsageAmbiguousWriteNotReapplied'`. Add `-race` for relevant Go memory races. A passing race run cannot establish distributed ordering. For manifest or Guest changes identify the paired-cluster observations still needed.
