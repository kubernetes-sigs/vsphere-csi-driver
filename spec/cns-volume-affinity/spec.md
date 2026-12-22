<!-- markdownlint-disable -->
# CNS volume zone and host affinity

CNS API: the `affinity` field of `CnsVolumeMetadata` (govmomi `cnstypes.CnsVolumeAffinity`), vCenter 9.2 or later.

| Term | Meaning |
|---|---|
| Zone affinity | The `topology.kubernetes.io/zone` values in the PV's required node affinity. Set at creation, immutable. |
| Host affinity | The `kubernetes.io/hostname` of a host-local PV, named in the same node selector term as its zone. |
| Affinity capability | The WCP capability `supports_cns_volume_affinity` (`common.CnsVolumeAffinity`). |
| Backfill | The full sync pass that sends affinity CNS does not return (§7.3). |

---

## 1. Background

With multiple clusters per vSphere zone, Supervisor CSI records zone affinity for each new block volume. A host-local volume also has host affinity, which binds it to the host selected at creation.

- **Where it is recorded:** on the Kubernetes persistent volume. It is immutable there: once set, it never changes for the life of the volume.
- **Scope:** Supervisor clusters only, not vanilla clusters.
- **What CNS knows today:**
  - When CSI creates a zonal volume, it passes CNS the clusters that back the namespace's zones (the "active clusters").
  - CNS uses them to choose a datastore, and knows which of those clusters the chosen datastore is reachable from.
  - CNS does not record which zones the volume ends up in, and does not return them.

## 2. Problem

### 2.1 The UI works out the zone from where the volume is now

CNS doesn't tell the UI which zone a volume belongs to. So the container volumes view in the vSphere Client works it out itself, for each Supervisor volume, every time the volume list loads. It does this in four steps.

1. **Find the datastore.** It takes the datastore the volume is on **right now**. If the volume spans several datastores, it uses only the first one.
2. **Find the clusters that can reach that datastore.** A datastore can be shared, so this can be one cluster or several.
3. **Choose one cluster:**
   - If only one cluster can reach the datastore, the UI uses it.
   - If several can, the UI keeps only the clusters that run the volume's Supervisor.
   - A Supervisor that spans several zones runs on a cluster in each of them, so several clusters can still remain. The UI then simply takes the first one in its list. That list has no defined order, so which cluster is chosen is effectively random.
4. **Use that cluster's zone.** The UI shows the zone of the chosen cluster. It always shows exactly one zone per volume.

The zone is therefore random only in one case: the datastore is reachable from clusters in more than one zone, and the Supervisor runs on more than one of those clusters.

For example, a Supervisor runs on cluster A in zone1 and cluster B in zone2, and datastore ds2 is shared by both clusters:

| Volume's current datastore | Clusters that can reach it | Cluster the UI picks | Zone shown |
|---|---|---|---|
| ds1, reachable only from cluster A | A | A | zone1 |
| ds2, reachable from clusters A and B | A, B | A or B, whichever comes first | zone1 or zone2 |

This leads to two problems:

- **Only one zone is ever shown.** A volume with affinity to both zone1 and zone2 appears as belonging to just one of them.
- **The zone shown depends on where the volume is now, not on its affinity.** The affinity is set at creation and never changes. But the zone the UI shows can change whenever the volume moves, and can even be a zone the volume has no affinity to.

### 2.2 Batch migrate relies on the zone the UI worked out

Batch migrate uses that zone in two places:

- **Grouping volumes.** It puts the selected volumes into groups that share the same namespace and the same zone shown in the UI. Supervisor and vanilla volumes are never in the same group.
- **Choosing destinations.** For a group of Supervisor volumes, it offers only datastores that can be reached from that group's zone, meaning at least one host in that zone can reach the datastore.

So when the UI shows the wrong zone, the volume ends up in the wrong group, and batch migrate offers the wrong set of destination datastores.

### 2.3 Example

1. Volume V has zone affinity zone1 and sits on ds1, which only zone1 clusters can reach.
2. The user batch-migrates V to ds2, which clusters in zone1 and zone2 can both reach. That is a valid move, because ds2 is reachable from zone1.
3. After the move, the UI looks at ds2's clusters. Both run the Supervisor, so it may pick the zone2 cluster and show V as zone2.
4. On the next migration, V is grouped under zone2, and only datastores reachable from zone2 are offered:
   - **Valid moves are hidden.** Datastores that only zone1 can reach are left out, although they match V's affinity. V can't be moved back to a zone1-only datastore.
   - **An invalid move is offered.** Datastores that only zone2 can reach are listed. Moving V to one would put it where pods running under its zone1 affinity can't reach it.

There is a related gap. When the UI can't work out a zone for a Supervisor group, it shows a warning and drops the zone check altogether. Any datastore can then be chosen.

## 3. Goals

CSI driver (this spec):

- Supply zones for all Supervisor block volumes whose Kubernetes PV has zone affinity, including newly provisioned, existing and re-registered volumes.
- Supply the host of a host-local volume that CSI registers, where CNS has no placement result.
- Use the existing metadata update API during full sync to backfill missing zones and, for host-local volumes, a missing host.
- Preserve compatibility with older vCenter versions, by sending the field only when vCenter supports it.

Work in other components that this spec depends on:

- **CNS (vCenter):** cache the zone set supplied by CSI in the CNS database and return it in volume queries. For host-local volumes, also record the host selected at creation. The rows are keyed by volume ID, which a datastore move does not change, so they survive the move although they are not stored on the FCD (§6.1).
- **vSphere Client:** display all zones for a volume, from CNS when available and otherwise from the existing datastore lookup, which then reports every zone the current datastore is reachable from. Group volumes for batch migrate by namespace and affinity, and offer only destination datastores in the volume's namespace: for a zonal volume, the datastore must belong to all of the volume's zones; for a host-local volume, the bound host must be able to access it.

## 4. Non-goals

- Filtering volumes by zone affinity or host affinity in either the CNS query API or the vSphere Client volume list.
- Supporting file volumes (including FVS-backed PVs) or volumes in vanilla Kubernetes or guest clusters.
- Assigning zone affinity to a volume whose Kubernetes PV has none.
- Calculating zone affinity in CNS from placement or storing zones inferred by the UI as the volume's affinity.

## 5. Design

Supervisor CSI owns the affinity metadata recorded on the Kubernetes PV. CSI supplies the PV's zone set to CNS. For a host-local volume, CNS also records the host selected by placement at creation. CNS caches both values only in its database and returns them in volume metadata.

### 5.1 How zone and host affinity are populated

```mermaid
flowchart TB
    subgraph csi["Supervisor CSI"]
        zones["After create, record the complete<br/>zone set on the Kubernetes PV."]
        sync["At registration or full sync, read PV affinity.<br/>Resolve the bound node to its vCenter<br/>host reference for a host-local volume."]
    end
    subgraph cns["CNS"]
        placement["During provisioning, select the datastore<br/>and, for a host-local volume, the host."]
        metadata["Accept affinity in volume metadata<br/>at registration or on update."]
        cache[("CNS database<br/>One row per zone and one for the bound host, if any.")]
    end
    placement -->|"Placement result"| zones
    placement -->|"Selected host at creation"| cache
    zones -->|"Post-create update with PV zones"| metadata
    sync -->|"Missing zones or host"| metadata
    metadata -->|"Supplied fields"| cache
    style csi fill:#f1f5fc,stroke:#6d8cb2,stroke-width:2px,color:#173948
    style cns fill:#eff7f5,stroke:#548c85,stroke-width:2px,color:#173948
```

### 5.2 Zonal volumes

1. **Dynamic provisioning.** CSI uses the placement result to determine the complete set of zones it records in the PV's node affinity. It sends that same set to CNS in the metadata update it already issues after creation. CNS can complete provisioning without waiting for zones or looking up cluster-to-zone associations.
2. **Static provisioning and re-registration.** CSI supplies the zone set for the PV when it registers the disk if the value is already available, or in a subsequent metadata update. For an existing PV, CSI reads its recorded node affinity even if the disk has moved since it was unregistered.
3. **Backfill.** During full sync, CSI compares the PV with the metadata CNS returns. If the PV has zones and CNS has none, CSI sends the full set in the existing metadata update. This covers pre-upgrade volumes, missed post-create updates and recovery after CNS loses a cached zone set.
4. **Display and migration (vSphere Client).** The vSphere Client shows the volume's zones in the volume list and details. For a zonal volume, the destination datastore must belong to the same namespace as the volume and to every zone in the volume's zone set. The datastore may also belong to additional zones. Batch migrate groups zonal volumes by namespace and exact zone set. It groups vanilla volumes separately.

#### UI fallback when CNS has no zones

The UI finds the clusters that can reach the volume's current datastore, collects their distinct vSphere zones and reports **all zones of that datastore**. It uses this set for display, migration grouping and destination checks while the CSI value is missing. These zones describe current datastore reachability. They can change after a move and are never written back to CNS. Once CNS returns the CSI-supplied zones, the UI uses those.

Volume V starts on datastore `ds1`, which belongs only to `zone1`. CSI records `zone1` as V's immutable zone affinity. A second datastore in the same namespace, `ds2`, belongs to both `zone1` and `zone2`, so V can move there. When CNS has cached V's affinity, it returns `zone1` both before and after the move. The UI therefore offers `ds1` as a destination for the return move.

| Zones returned by CNS | Zones the UI shows on ds2 | Datastores in V's namespace that pass the zone check |
|---|---|---|
| zone1 | zone1 | Datastores that belong to zone1, including ds1 |
| No cached zones | zone1, zone2 (from ds2) | The fallback requires both of ds2's zones and temporarily excludes ds1. V's PV still specifies zone1. |

### 5.3 Host-local volumes

1. **Dynamic provisioning.** CNS records the host from the placement result when it creates the volume on that host's local datastore. The host is available in query results as soon as creation completes.
2. **Zone update.** CSI sends only the zone recorded on the PV in its subsequent metadata update. It does not query CNS first and does not send the host, which CNS already holds from placement. A host-local volume can therefore have a host before it has a cached zone, and both afterwards. Full sync can fill in a missing zone even when the host is already present.
3. **Re-registration and backfill.** Registering an existing disk produces no new placement result. CSI resolves the bound node in the PV's node affinity to its vCenter host reference and supplies it to CNS. During full sync, CSI uses the same lookup to restore a missing host through the existing metadata update, even if CNS already has the zone.
4. **Display and migration (vSphere Client).** The UI shows the host and the zone in the volume list and details. While the zone is missing, the Zones column uses the same all-datastore-zones fallback. Batch migrate groups host-local volumes separately by namespace and bound host. The UI offers destination datastores that belong to the volume's namespace, are mounted on and accessible from that host, and satisfy the existing storage policy checks. After relocation, CNS returns the same bound host it returned before the move.

## 6. CNS metadata and persistence

The new CNS API version adds an optional `affinity` field of type `CnsVolumeAffinity` to `CnsVolumeMetadata`. The existing metadata update carries CSI's values. Synchronous and asynchronous volume queries return the field when the caller requests metadata (`VOLUME_METADATA`) or leaves the selection empty. An older API caller continues to receive the metadata shape it understands.

| Field | Meaning in a query result |
|---|---|
| `affinity.zones[]` | The zone names supplied by CSI, each returned once, sorted by name. Absent until supplied. |
| `affinity.host` | The single vCenter `HostSystem` reference for a host-local volume. May appear alongside `zones[]`. |

When CNS has neither cached zones nor a bound host for a volume, it omits the optional `affinity` field from that volume's `CnsVolumeMetadata` in the query response.

CSI owns the affinity values. On a metadata update, CNS accepts each field CSI supplies. A supplied `zones[]` replaces the entire cached zone set, and a supplied `host` replaces the cached host. CNS preserves any field CSI omits. For example, if CNS has cached both `zone1` and `zone2` and CSI sends only `zones: [zone1]`, CNS drops `zone2` from the cache and retains any cached host. Repeating the update produces the same result. A nil `affinity` leaves both fields as they are, and an empty `zones[]` is not sent, so neither field can be cleared through this API.

### 6.1 Storage and lifecycle

The CNS database holds one volume-level `vsphere_zone` row per distinct zone supplied by CSI and one `vsphere_host` row for a host-local volume's bound host. An affinity-only update writes only the database.

| Operation | CNS behaviour |
|---|---|
| Dynamic provisioning (all volumes, including volumes created from snapshots and linked clones) | Each new volume has its own affinity record in CNS. For a host-local volume, record the host selected for that volume at creation. Cache the zones CSI sends for the new volume's PV in the post-create metadata update. |
| Ordinary metadata update or restart | Preserve the cached value of each omitted field. On restart, load the zones and host from the database. |
| Refresh system labels from first-class disk (FCD) metadata | Keep the cached zones and host. The database holds the only CNS copy of these values. |
| Datastore move | Preserve the cached zone set and, for a host-local volume, its original bound host. The rows are keyed by volume ID, which the move does not change. The relocate path updates the volume's row in place and rebuilds only the system labels, so the affinity rows are not touched. If CNS instead deletes the volume record, for example because it cannot find the volume during the relocate, the affinity is lost with it and full sync restores it. |
| Rediscovery after loss of the database record | Omit missing fields from query results. CSI restores the PV's zones and, for a host-local volume, its original host binding during full sync (§7.3). The UI shows all zones of the current datastore while zones are missing. |
| Unregister or delete | Remove the registration's affinity rows from the database. On re-registration, CSI supplies the PV's zones and, for a host-local volume, its bound host. |

## 7. CSI driver implementation

### 7.1 Gating

CSI sends `affinity` only when all of these hold. Otherwise it leaves the field nil, so CNS keeps whatever it holds and never gains affinity for a volume that has none.

| Condition | Where |
|---|---|
| Cluster flavor is `WORKLOAD` (Supervisor) | `getCnsVolumeAffinity` |
| The affinity capability is enabled | `IsCnsVolumeAffinityEnabled` |
| The PV is a CSI block volume (not a file volume, not FVS-backed) | `getCnsVolumeAffinity`, `pvUpdated`, backfill |
| The PV's required node affinity names at least one zone | `getZonesFromNodeAffinityRules` |

The capability is how CSI learns that vCenter supports the field. The syncer reads it once at startup into `IsCnsVolumeAffinityEnabled`, because `IsFSSEnabled` re-reads the capabilities CR on every call for late-enablement capabilities. It is listed in `WCPFeatureStatesSupportsLateEnablement`: when it is off at startup, the syncer polls for it and restarts when it turns on, as it does for the other late-enabled capabilities.

The host is added only when `supports_host_local_storage` (`IsHostLocalStorageEnabled`, also latched at startup) is enabled as well.

### 7.2 Building the affinity from a PV

- **Zones:** every `topology.kubernetes.io/zone` value with operator `In`, across all required node selector terms, sorted and de-duplicated. The order in the PV is not stable, so the result is sorted so that it compares cleanly with what CNS returns.
- **Host:** the lower-cased `kubernetes.io/hostname` of a host-local PV, resolved to a `HostSystem` MoID with the node name to ESXi host MoID map (`GetNodeNameToHostMoIDMap`). On a Supervisor the node name equals the hostname label. The map is built from the `vmware-system-esxi-node-moid` annotation, so a VirtualNode never resolves to a host. CSI sends no host when:
  - no node selector term names both a zone and a hostname. A PV that names a hostname without a zone predates host-local provisioning;
  - the terms name more than one distinct hostname, so a single host can't be chosen;
  - the node is not in the map yet, for example right after the syncer starts. CSI never guesses the host. A later event or full sync cycle adds it.

The PVs that dynamic host-local provisioning and host-local `CnsRegisterVolume` create both carry `{zone, hostname}` in one term, so both qualify.

### 7.3 Where CSI sends affinity

| Path | Code | Affinity carried |
|---|---|---|
| Metadata update on a PV event (Pending→Available/Bound, and every later PV label change) for a dynamically provisioned PV | `csiPVUpdated` | Zones only. CNS records the host of a dynamic host-local volume from placement. CSI does not query CNS before this update. |
| Metadata update on a PV event for a PV CSI did not provision: PVs created by `CnsRegisterVolume`, and static PVs CNS already knows | `csiPVUpdated` | Zones and resolvable host. There is no placement result, so the host comes from the PV. |
| `CreateVolume` for an admin static PV that CNS does not know yet | `createCnsVolume` | Zones and resolvable host |
| `CreateVolume` that full sync issues for a volume CNS lost | `fullSyncGetVolumeSpecs` | Zones only. The backfill in a later cycle adds the host, because this cycle's CNS query predates the create. |
| Full sync backfill | `fullSyncBackfillAffinity` | Only what CNS lacks (below) |
| All other metadata writers (PVC and pod events, full sync label updates) | | Nil, so CNS keeps its value |

CSI does not add affinity to the `CreateVolume` spec for dynamic provisioning: the PV, and so its zones, does not exist until after creation.

**Backfill.** The PV event that first records affinity is not repeated, and full sync skips a volume whose Kubernetes metadata already matches CNS. So volumes registered before the capability was enabled, and volumes whose first update failed, need a separate pass. On a Supervisor with the capability enabled, after the cycle's other creates and updates have finished, full sync:

1. Reads the affinity CNS returns from the cycle's `VOLUME_METADATA` query.
2. For each block volume whose PV yields an affinity (§7.2), builds the part CNS lacks: the zones when CNS returns none, and the host when the PV yields one and CNS returns none. It never sends a value CNS already holds, and it does not replace a host CNS holds.
3. Sends one `UpdateVolumeMetadata` per volume. The spec carries only the container cluster and the affinity, with no entity metadata, so the other full sync updates are not repeated.

The pass keeps no state between cycles. It compares the PVs with what CNS returns in this cycle, so a volume whose update succeeds drops out of the next cycle and a volume whose update fails is sent again. As in the other full sync updates, a failed update is logged and the pass goes on to the next volume. There is no per-cycle cap: with no state between cycles, a cap would let volumes that always fail use it up and starve the rest, and it would delay the first catch-up. A backfill that never catches up is caught by an alert instead (see Observability). A `NotFound` fault on the call means the volume is gone and is not counted as a failure.

The specs come from a snapshot taken at the start of the cycle, and in the Workload flavor `UpdateVolumeMetadata` re-registers a volume that CNS reports as not registered. So each call holds the per-VC volume operations lock, the one PV deletion unregisters under, and first re-reads the PV from the API server. The volume is skipped if its PV is gone, is being deleted, no longer names the volume, or is Released with reclaim policy `Delete`. A volume unregistered while the pass runs is therefore never re-registered by it. The lock is taken per volume, so the pass never holds off PV deletion for long. PVs that are Released with reclaim policy `Delete` are also left out when the specs are built, as `pvUpdated` does.

**Observability.** The `vsphere_cns_volume_affinity_pending{vc}` gauge reports how many volumes still need zones or a host after each cycle's comparison. It is set before the updates are sent, so a cycle that updates every volume still reports them until the next cycle sets it to zero. Each cycle that sends updates logs one line with the number updated, failed, skipped and needed.

**Alert.** A value that stays above zero across cycles means the backfill is not catching up. Every pending volume is then sent again in every cycle, and each send holds the volume operations lock. Recommended Prometheus rule, for operators to add to their monitoring (CSI does not install it):

```yaml
- alert: CnsVolumeAffinityBackfillStuck
  expr: max by (vc) (last_over_time(vsphere_cns_volume_affinity_pending[1h])) > 0
  for: 2h
  labels:
    severity: warning
  annotations:
    summary: "CNS volume affinity backfill is not catching up on {{ $labels.vc }}"
    description: "{{ $value }} volume(s) still have no zones or host in CNS after several full sync cycles."
```

Two hours is four cycles at the 30-minute full sync interval, which is both the default and the maximum. A first catch-up that itself runs longer than that can also fire the alert, which then clears by itself.

The gauge exists only in the syncer process that ran the cycle, so its series ends when the syncer restarts or leadership moves. `last_over_time(...[1h])` carries the last value across that gap. Without it, such a gap restarts the two hours, and a stuck backfill never fires the alert if the syncer restarts more often than that. The `for` must stay longer than the 1h window plus one full sync interval, or a normal catch-up fires the alert. For the same reason, the alert can take up to an hour to clear if the syncer restarts just after the backfill has caught up.

If one Prometheus scrapes several Supervisors, also group by the label that identifies the Supervisor.

To find the cause, compare the counts in the syncer log line `affinity backfill updated ... volume(s)` over a few cycles:

| Pattern | Likely cause |
|---|---|
| `updated` stays close to `needed` | CNS accepts the updates but does not return the affinity: vCenter does not persist it, or the client did not negotiate a CNS API version that has the field. |
| `failed` stays above zero | CNS rejects the updates. The `failed to set affinity of volume` warnings give the error for each volume. |
| `skipped` stays above zero | The PV could not be read from the API server, as the `skipping affinity of volume` warnings show, or it was deleted or replaced during the cycle. |
| No such log line in recent cycles | The backfill did not run, so the gauge keeps its last value. Look for the `skipping the affinity backfill this cycle` error, or for `CSI full sync failed with error` when the cycle stopped before it reached the backfill. |

### 7.4 Tests

| File | Covers |
|---|---|
| `pkg/syncer/cns_volume_affinity_test.go` | Zone extraction, gating, `csiPVUpdated` update and static create, full sync create spec |
| `pkg/syncer/cns_volume_affinity_hostlocal_test.go` | Hostname extraction rules, node map gating, host in `csiPVUpdated` and in backfill specs |
| `pkg/syncer/fullsync_affinity_test.go` | Backfill selection, failures going on to the next volume, retry on the next cycle, `NotFound` handling, and the lock and PV re-check before each call |

## 8. Compatibility and upgrades

The table describes the zone information available to the updated UI. vCenter 9.2 introduces the affinity field and support for host-local provisioning. CSI checks the affinity capability (§7.1) before sending the field.

| CSI | vCenter | Who populates cached zones | Zone source in the updated UI |
|---|---|---|---|
| Affinity-aware | 9.2 or later | CSI after provisioning or registration, and during full sync for missing zones | Cached PV zones when present. All zones of the current datastore until then. |
| Older | 9.2 or later | Older CSI sends no zones | All zones of the current datastore for a volume without cached zones. CNS can return a cached placement host. If that entry is lost, recovery requires an affinity-aware CSI. |
| Affinity-aware | Earlier than 9.2 | CSI omits the unsupported field | All zones of the current datastore when the updated UI is in use. |
| Older | Earlier than 9.2 | Neither component supports the field | All zones of the current datastore when the updated UI is in use. |

For new volumes, the gap normally lasts until CSI sends the first post-create metadata update. For existing volumes it lasts until a full sync cycle reaches the volume. Full sync runs every 30 minutes by default and backfills every volume that needs it in each cycle, so existing volumes catch up in the first cycle after the capability is enabled. A volume whose update fails, or whose record CNS loses again, is sent in the next cycle. An older UI retains the single-zone behaviour described in §2.

Older CSI drivers omit the field from their metadata updates, including full sync, and CNS preserves its value.

## 9. Options considered

### 9.1 Having CNS populate zone affinity

The original proposal had CNS map the chosen datastore's fully mounted clusters to vSphere zones during provisioning. CSI would fill in older volumes during full sync. This would make zones available immediately for new volumes, even with an older CSI.

The difficulty is knowing which zones Kubernetes recorded. CSI uses the Supervisor's view of topology to set the PV's immutable affinity. A datastore can also be reachable from a cluster outside that Supervisor. If CNS included that cluster's zone, it could persist a broader set than the PV allows. Re-registration poses a similar problem. A disk whose PV is bound to `zone1` can be re-registered on a datastore shared by `zone1` and `zone2`. If CNS cached both datastore zones, queries would incorrectly report `zone2` as part of the PV's affinity until CSI supplied the correct set.

Having CSI send the PV's zone set in its existing metadata update avoids a second calculation and the extra vCenter lookup or dependency on storage policy placement to return zones. The trade-off is the interval before the update arrives, when the UI uses all zones of the current datastore. The host-local placement result already identifies the selected host directly, so CNS can record that host at creation.

### 9.2 Carrying affinity in the CNS API

`CnsVolumeMetadata` describes the volume as a whole. Its `entityMetadata` array contains entries such as `CnsKubernetesEntityMetadata`, each describing one Kubernetes object. Affinity belongs to the volume across changes to its pods, claims and entity metadata. An optional field on `CnsVolumeMetadata` also works in both directions. CSI can set it through the existing metadata update, including during backfill, and the UI can read it in a volume query. Older callers receive the metadata defined by their API version. Their full-sync updates can omit the field and CNS preserves its value.

| Alternative | Why it was discarded |
|---|---|
| Add a synthetic zone entry alongside the Kubernetes entities | Older CSI compares the entries in CNS with the PVs, claims and pods in Kubernetes. It sees the extra zone entry as stale and asks CNS to delete it. Refusing the deletion would trigger the same request on every full sync. |
| Add a CNS-specific zone label to an existing Kubernetes entity | During full sync, older CSI resends the object's Kubernetes labels, removing a label that exists only in CNS. Some newer drivers preserve selected PV labels, but that exception does not cover older drivers or preserve multiple zones under the same label key. |
| Add a non-Kubernetes entity type to the same array | Older CSI assumes each entry is Kubernetes entity metadata and can crash during full sync on an unfamiliar type. The existing CNS update path also accepts only Kubernetes entries in that array. |
| Add a field directly to the volume returned by a query | The volume object is a query result. Existing metadata updates cannot set a field there, so backfilling existing volumes would require another API. |

### 9.3 Storing zone and host affinity on the FCD

An FCD copy would make the zones and bound host available as soon as CNS rediscovered a disk. It would also require CNS to maintain affinity keys on disk. With database-only storage, CSI can restore the original zones and host binding from the PV's node affinity during full sync. The UI can use datastore zones during that recovery interval.
