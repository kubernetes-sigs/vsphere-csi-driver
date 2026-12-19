# Placement, migration and topology

Start with [placement](../../../../../pkg/csi/service/common/placementengine), [topology caches](../../../../../pkg/csi/service/common/commonco/k8sorchestrator/topology.go), [node topology](../../../../../pkg/syncer/cnsoperator/controller/csinodetopology) and [storage pools](../../../../../pkg/syncer/storagepool). Follow the actual datastore back to the PV the scheduler sees.

## Test a placement decision in both directions

- Under Immediate and WaitForFirstConsumer, intersect requisite topology, policy, capacity, source locality and reachable hosts. Vary preferred order and remove the first candidate. Could fallback select an inaccessible datastore or unnecessarily reject a viable one? Verify a pod can schedule and mount in the advertised topology.
- Reverse the lookup from chosen datastore to actual accessible segments. Check the flavor's promise about requested versus reachable zones. Preserve alternatives between selector terms and conjunction within a term. Compare CSI response, PV node affinity, PVC annotations and [CNS metadata repair](../../../../../pkg/syncer/fullsync_affinity.go). Lose the second write and confirm repair when the first already matches.
- In two vCenters, reuse a tag or datastore display name with different URLs. Partition one inventory, refresh preferred tags and count queries per candidate. A missing answer from one site must not authorize cleanup of its pools. Check [pool reconciliation](../../../../../pkg/syncer/storagepool/intended_state.go) and [decommission](../../../../../pkg/syncer/storagepool/diskDecommissionController.go) for stale eligibility during relocation.

## Identify the node the next consumer expects

- For [PodVM v2](../../../../../spec/podvmv2-changes-for-zonal-volume/design.md), compare [virtual node handling](../../../../../pkg/csi/service/common/commonco/k8sorchestrator/virtual_node.go) with host-backed nodes during upgrade. Move a PodVM between hosts in one zone. Verify which identity belongs in published nodes and which topology keys a virtual node can substantiate. Test host-local paths separately from shared zonal volumes.
- For registration, follow the Node event through driver registration, topology discovery and scheduler consumption. Determine which fields another controller owns. Exercise partial startup, replacement during an update and an old cluster role with the new binary. Verify [registration gating](../../../../../pkg/csi/service/common/commonco/k8sorchestrator/wcp_node_gating_test.go) before assuming that combination runs.
- For migrated storage, distinguish the in-tree path, translated CSI ID and [migration mapping](../../../../../pkg/apis/migration). Inspect PV-backed and inline attachment sources. Test deletion after translation or mapping lookup fails. Prove the supported migration mode and sidecar version reach that source before treating an absent name as lost state.

For site-failure tests identify the actual leader of each affected sidecar and syncer. A controller pod running on one site cannot establish all lease holders or which failover the test exercised.
