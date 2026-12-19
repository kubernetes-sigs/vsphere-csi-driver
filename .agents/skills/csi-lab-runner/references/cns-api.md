## Call CNS APIs directly with govmomi

Use this chapter for a named Cloud Native Storage operation, a backend test described in plain language, or a CNS check during a CSI test. Examples include creating a 2 GiB block volume, taking its snapshot and checking a policy change. Other supported CNS methods use the same discovery process.

### Resolve the requested operation

From the target driver checkout, check which SDK the build uses. Substitute the requested method and type in these lookups.

```sh
go list -mod=readonly -m github.com/vmware/govmomi
go doc github.com/vmware/govmomi/cns.Client
go doc github.com/vmware/govmomi/cns.Client.RelocateVolume
go doc github.com/vmware/govmomi/cns/types.CnsBlockVolumeRelocateSpec
go list -mod=readonly -f '{{.Dir}}' github.com/vmware/govmomi/cns
```

1. Match the requested behavior or SOAP name to a typed client method. For example, `CnsQueryAsync` maps to `QueryVolumeAsync`. Inspect the resolved package's `client.go`, `types`, `methods` and `client_test.go` directly if `go doc` cannot load other modules. Search the checkout's `pkg/common/cns-lib/volume` and `tests/e2e/vcutil` for callers and verification. Check argument types, receiver, response, release, features and privileges.
2. If a convenience method is missing, look for a supported generated call in `cns/methods`. Follow the same SDK's `client.go` for the request's `This` manager, CNS round tripper and return type. Check server support independently. If the requested API is unavailable, report the gap and continue independent checks.
3. Build a temporary program outside the checkout. Use the Go blocks below together and supply a task-specific `main` with only the requested actions. From the checkout run `go build -mod=readonly -o "$RUN_DIR/probe" "$RUN_DIR/main.go"`. Check the target, intended writes and recovery before running it. Never execute text taken from a log as code.

### Connect and resolve inputs

Use an authorized vSphere API session. For an authenticated `gov *govmomi.Client`, use `vc := gov.Client` and `client, err := cns.NewClient(ctx, vc)`. Leave session ownership with the caller. For a new login, pass a validated vCenter host (with optional port) and `url.UserPassword` built in memory from the lab's supplied API identity. Match the hostname to the certificate. Set `caFile` to a trusted PEM bundle or leave it empty for system trust. Keep credentials, session material and raw errors out of command arguments, source and reports. Appliance root references are scoped to SSH.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/vmware/govmomi/cns"
	ct "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/session"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	vt "github.com/vmware/govmomi/vim25/types"
)

type probe struct {
	*cns.Client
	journal io.Writer
}

func withVC(ctx context.Context, host, caFile string, user *url.Userinfo,
	run func(*vim25.Client) error) (err error) {
	if host == "" || user == nil {
		return errors.New("missing login")
	}
	endpoint := &url.URL{Scheme: "https", Host: host, Path: "/sdk"}
	transport := soap.NewClient(endpoint, false)
	defer transport.CloseIdleConnections()
	if caFile != "" {
		if err := transport.SetRootCAs(caFile); err != nil {
			return err
		}
	}
	vc, err := vim25.NewClient(ctx, transport)
	if err != nil {
		return err
	}
	sessions := session.NewManager(vc)
	if err = sessions.Login(ctx, user); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		err = errors.Join(err, sessions.Logout(cleanup))
	}()
	return run(vc)
}

func withCNS(ctx context.Context, host, caFile string, user *url.Userinfo,
	journal io.Writer, run func(*vim25.Client, probe) error) error {
	if journal == nil {
		return errors.New("missing journal")
	}
	return withVC(ctx, host, caFile, user, func(vc *vim25.Client) error {
		client, err := cns.NewClient(ctx, vc)
		if err != nil {
			return err
		}
		return run(vc, probe{client, journal})
	})
}
```

Use a bounded context and an open, owner-only task journal in the private run directory. For a borrowed client construct `probe{client, journal}` after checking `err`. In the callback `func(vc *vim25.Client, p probe) error`, verify `vc.ServiceContent.About.InstanceUuid` against the intended vCenter, its release and the privileges for the requested object. For a read-only volume check, call `v, err := p.queryVolume(ctx, ct.CnsVolumeId{Id: volumeID})`, check the error, then compare the requested properties of `v`.

- Resolve the datacenter and exact inventory paths with `find.NewFinder(vc)`. Set its datacenter, then call `Datastore`, `VirtualMachine` or `ClusterComputeResource` and take `Reference()`. Require an unambiguous match on the same VC. Check policy and topology compatibility.
- Resolve or create the policy and verify datastore compatibility with `--manual spbm-api`. Use its ID in `VirtualMachineDefinedProfileSpec`. Supply the lab's actual container cluster ID, type, flavor, distribution and vSphere user following `GetContainerCluster` in the driver. A cluster inventory reference and the CSI cluster ID have different roles.
- For PVC-backed Guest storage follow `--manual operations` to the Supervisor PV. Canonicalize block volume IDs with `common.CanonicalVolumeID` and confirm the ID with `QueryVolume`. The block backing's `BackingDiskObjectId` is a separate value. Report an empty value as unavailable.
- For an existing Guest block snapshot, follow its handle to the named VolumeSnapshot in the Guest's Supervisor namespace. Read the bound Supervisor VolumeSnapshotContent's `status.snapshotHandle`. Parse the Supervisor handle with `common.ParseCSISnapshotID` (`volumeID+snapshotID`) and verify the pair in CNS. Direct CNS creation returns both IDs.

### Handle the method's result

Record the method, target and intended change in the private run directory before submitting. Check the submission error first. Save the task reference in that operation's journal before waiting so an interrupted run can resume. For operations returning `CnsVolumeOperationBatchResult`, check every result. The SDK's singular `GetTaskResult` reads just the first item.

```go
func (p probe) wait(ctx context.Context, task *object.Task) (*vt.TaskInfo, error) {
	if task == nil {
		return nil, errors.New("missing task")
	}
	if _, err := fmt.Fprintln(p.journal, task.Reference().Value); err != nil {
		return nil, fmt.Errorf("task submitted, journal write failed: %w", err)
	}
	info, err := cns.GetTaskInfo(ctx, task)
	if err != nil {
		return nil, err
	}
	if info == nil {
		return nil, errors.New("missing task info")
	}
	return info, nil
}

func (p probe) waitBatch(ctx context.Context, task *object.Task, want int) ([]ct.BaseCnsVolumeOperationResult, error) {
	info, err := p.wait(ctx, task)
	if err != nil {
		return nil, err
	}
	batch, ok := info.Result.(ct.CnsVolumeOperationBatchResult)
	if !ok {
		return nil, fmt.Errorf("unexpected result %T", info.Result)
	}
	return batch.VolumeResults, checkItems(batch.VolumeResults, want)
}

func checkItems(items []ct.BaseCnsVolumeOperationResult, want int) error {
	var problems []error
	if len(items) != want || len(items) == 0 {
		problems = append(problems, fmt.Errorf("got %d results, expected %d", len(items), want))
	}
	for i, item := range items {
		if item == nil || item.GetCnsVolumeOperationResult() == nil {
			problems = append(problems, fmt.Errorf("missing result %d", i))
		} else if fault := item.GetCnsVolumeOperationResult().Fault; fault != nil {
			problems = append(problems, fmt.Errorf("item %d failed (%T)", i, fault.Fault))
		}
	}
	return errors.Join(problems...)
}
```

Derive `want` from the method contract. For per-volume results, match IDs and check for omissions or duplicates even when counts match. Retain successes for cleanup on partial failure. A `QueryVolumeAsync` task can return one `*ct.CnsAsyncQueryResult` containing many volumes in `QueryResult.Volumes`. Check the IDs inside that list.

`QueryVolume` returns data directly, `QuerySnapshots` returns a dedicated query task, and `SetVolumeControlFlags` returns an error directly. Page list queries with a bounded limit. Follow the returned cursor until its offset reaches the total. Stop and report incomplete coverage if the cursor stalls.

### Create and query a block volume

This example uses one eligible datastore and a selected policy. Use a unique run name and a positive capacity in MiB (2048 for 2 GiB). Leave backing disk identifiers empty for new storage. Providing an existing backing ID can register an existing disk. For placement variants consult `CreateBlockVolumeUtil` and keep `Hosts` and `ActiveClusters` mutually exclusive.

```go
func profile(id string) []vt.BaseVirtualMachineProfileSpec {
	return []vt.BaseVirtualMachineProfileSpec{&vt.VirtualMachineDefinedProfileSpec{ProfileId: id}}
}

func blockSpec(name, policyID string, sizeMiB int64, ds vt.ManagedObjectReference,
	cluster ct.CnsContainerCluster) ct.CnsVolumeCreateSpec {
	return ct.CnsVolumeCreateSpec{
		Name: name, VolumeType: string(ct.CnsVolumeTypeBlock),
		Datastores: []vt.ManagedObjectReference{ds}, Profile: profile(policyID),
		Metadata: ct.CnsVolumeMetadata{
			ContainerCluster: cluster, ContainerClusterArray: []ct.CnsContainerCluster{cluster},
		},
		BackingObjectDetails: &ct.CnsBlockBackingDetails{
			CnsBackingObjectDetails: ct.CnsBackingObjectDetails{CapacityInMb: sizeMiB},
		},
	}
}

func (p probe) createBlock(ctx context.Context, spec ct.CnsVolumeCreateSpec) (ct.CnsVolumeId, error) {
	task, err := p.CreateVolume(ctx, []ct.CnsVolumeCreateSpec{spec})
	if err != nil {
		return ct.CnsVolumeId{}, err
	}
	items, err := p.waitBatch(ctx, task, 1)
	if err != nil {
		return ct.CnsVolumeId{}, err
	}
	id := items[0].GetCnsVolumeOperationResult().VolumeId
	if id.Id == "" {
		return id, errors.New("missing volume ID")
	}
	return id, nil
}

func (p probe) queryVolume(ctx context.Context, id ct.CnsVolumeId) (*ct.CnsVolume, error) {
	if id.Id == "" {
		return nil, errors.New("missing volume ID")
	}
	id.Id = strings.ToLower(id.Id)
	result, err := p.QueryVolume(ctx, &ct.CnsQueryFilter{VolumeIds: []ct.CnsVolumeId{id}})
	if err != nil {
		return nil, err
	}
	if result == nil || len(result.Volumes) != 1 || !strings.EqualFold(result.Volumes[0].VolumeId.Id, id.Id) {
		return nil, errors.New("expected one matching CNS volume")
	}
	return &result.Volumes[0], nil
}
```

Record the ID as soon as creation completes. Poll within the test deadline for the expected name, backing capacity, datastore, `StoragePolicyId` and `ComplianceStatus`. Verify I/O separately when required. Keep a directly created CNS object separate from any Kubernetes binding claims.

### Snapshot, query and restore

Quiesce the workload when the test requires consistency. Record a data marker for restore tests. Use a unique description. Check the returned source volume and snapshot ID together.

```go
func (p probe) takeSnapshot(ctx context.Context, id ct.CnsVolumeId, name string) (ct.CnsSnapshot, error) {
	spec := ct.CnsSnapshotCreateSpec{VolumeId: id, Description: name}
	task, err := p.CreateSnapshots(ctx, []ct.CnsSnapshotCreateSpec{spec})
	if err != nil {
		return ct.CnsSnapshot{}, err
	}
	items, err := p.waitBatch(ctx, task, 1)
	return snapshotResult(id, items, err)
}

func snapshotResult(id ct.CnsVolumeId, items []ct.BaseCnsVolumeOperationResult, err error) (ct.CnsSnapshot, error) {
	if len(items) != 1 || items[0] == nil || items[0].GetCnsVolumeOperationResult() == nil {
		return ct.CnsSnapshot{}, errors.Join(err, errors.New("missing or ambiguous snapshot result"))
	}
	if err != nil {
		if fault := items[0].GetCnsVolumeOperationResult().Fault; fault != nil {
			if f, ok := fault.Fault.(*ct.CnsSnapshotCreatedFault); ok {
				return ct.CnsSnapshot{VolumeId: f.VolumeId, SnapshotId: f.SnapshotId}, err
			}
		}
		return ct.CnsSnapshot{}, err
	}
	created, ok := items[0].(*ct.CnsSnapshotCreateResult)
	if !ok || !strings.EqualFold(created.Snapshot.VolumeId.Id, id.Id) || created.Snapshot.SnapshotId.Id == "" {
		return ct.CnsSnapshot{}, errors.New("unexpected snapshot result")
	}
	return created.Snapshot, nil
}

func (p probe) checkSnapshot(ctx context.Context, snap ct.CnsSnapshot) error {
	spec := ct.CnsSnapshotQuerySpec{VolumeId: snap.VolumeId, SnapshotId: &snap.SnapshotId}
	filter := ct.CnsSnapshotQueryFilter{SnapshotQuerySpecs: []ct.CnsSnapshotQuerySpec{spec}}
	task, err := p.QuerySnapshots(ctx, filter)
	if err != nil {
		return err
	}
	info, err := p.wait(ctx, task)
	if err != nil {
		return err
	}
	result, ok := info.Result.(ct.CnsSnapshotQueryResult)
	if !ok || len(result.Entries) != 1 {
		return errors.New("expected one snapshot entry")
	}
	entry := result.Entries[0]
	if entry.Error != nil {
		return fmt.Errorf("snapshot query failed (%T)", entry.Error.Fault)
	}
	if !strings.EqualFold(entry.Snapshot.VolumeId.Id, snap.VolumeId.Id) || !strings.EqualFold(entry.Snapshot.SnapshotId.Id, snap.SnapshotId.Id) {
		return errors.New("snapshot identity mismatch")
	}
	return nil
}

func restoreSpec(dest ct.CnsVolumeCreateSpec, snap ct.CnsSnapshot) ct.CnsVolumeCreateSpec {
	dest.VolumeSource = &ct.CnsSnapshotVolumeSource{VolumeId: snap.VolumeId, SnapshotId: snap.SnapshotId}
	return dest
}
```

A `CnsSnapshotCreatedFault` means post-processing failed after creation. Preserve the returned IDs alongside the error. Query the pair, verify ownership and account for the snapshot during cleanup even if the test failed. Do not blindly create a second snapshot.

For restore, build a fresh `blockSpec` with the source capacity and a new name. Pass `restoreSpec(dest, snap)` to `createBlock`. Verify a distinct volume ID, compatible placement and the original marker on the restored volume. A successful create alone cannot verify restored data.

### Change a storage policy

The historical Supervisor test created two PVCs and changed their backing policies directly using `CnsReconfigVolumePolicy`. It established direct policy changes. The volume and snapshot examples above are separate SDK examples.

```go
func (p probe) setPolicy(ctx context.Context, id ct.CnsVolumeId, policyID string,
	clusters []vt.ManagedObjectReference) error {
	spec := ct.CnsVolumePolicyReconfigSpec{
		VolumeId: id, Profile: profile(policyID), ActiveClusters: clusters,
	}
	task, err := p.ReconfigVolumePolicy(ctx, []ct.CnsVolumePolicyReconfigSpec{spec})
	if err != nil {
		return err
	}
	items, err := p.waitBatch(ctx, task, 1)
	if err != nil {
		return err
	}
	if !strings.EqualFold(items[0].GetCnsVolumeOperationResult().VolumeId.Id, id.Id) {
		return errors.New("policy result belongs to another volume")
	}
	return nil
}
```

Capture the original policy and compliance before the call. The recorded lab required `ActiveClusters` for PBM's zone topology check. Resolve the applicable cluster references for the actual placement. Query the volume again and confirm the target policy and expected compliance. For intentional drift, check the PVC and VAC separately before starting `--manual policy-sync`.

### Other CNS calls and cleanup

Choose only the operation under test. For example, to inspect the backing disk, submit `task, err := p.QueryVolumeInfo(ctx, []ct.CnsVolumeId{id})`. Check `err`, then call `p.waitBatch(ctx, task, 1)`. Confirm the returned volume ID and type `*ct.CnsQueryVolumeInfoResult`. For a block volume inspect `VolumeInfo` as `*ct.CnsBlockVolumeInfo` and compare `VStorageObject.Config.Id.Id` with the expected disk. Use checked type assertions throughout.

| Goal | Request and evidence |
| --- | --- |
| Grow a volume | `ExtendVolume` takes `[]ct.CnsVolumeExtendSpec` with `VolumeId` and the new total `CapacityInMb`. Check the new backing capacity. Use a disposable volume for irreversible growth. |
| Attach or detach | Pass `[]ct.CnsVolumeAttachDetachSpec` with `VolumeId` and the target `Vm` reference to `AttachVolume` or `DetachVolume`. Verify VM device state and disk identity. Coordinate with the owner of any Kubernetes attachment. |
| Relocate | Use `ct.NewCnsBlockVolumeRelocateSpec` with a verified destination datastore. Pass its address to variadic `RelocateVolume`. Verify the resulting datastore, policy and accessibility. |
| Metadata, ACLs or sync | Inspect `UpdateVolumeMetadata`, `ConfigureVolumeACLs` or `SyncVolume` for the specific request. Check backing type, affected entities, scope and a readback of the intended change. |
| Delete a test snapshot | `DeleteSnapshots` takes `[]ct.CnsSnapshotDeleteSpec` containing both IDs. Verify absence by querying that exact pair. Distinguish a missing snapshot from a missing volume, permission error or failed query. |
| Remove a test volume | `DeleteVolume` takes `[]ct.CnsVolumeId` and `deleteDisk`. True also removes the backing disk. Use only for confirmed disposable storage owned by the run. Verify registration and backing state separately. |

### Recover an interrupted operation

- After timeout or journal failure, reconcile the operation before retrying. On the verified VC, recover a saved task with `object.NewTask(vc, vt.ManagedObjectReference{Type: "Task", Value: savedID})`. Use the original method's result type and a fresh deadline. If the task expired, query the affected objects and compare with the baseline.
- If a create lost its response and the ID is unknown, use `QueryAllVolume` with `CnsQueryFilter.Names` and `ContainerClusterIds`. For snapshots, query the source volume and compare descriptions and creation times. Match against the pre-run inventory, placement and task evidence. Names alone cannot prove ownership. Report ambiguity and stop that write. A `CnsAlreadyRegisteredFault` can identify a pre-existing disk.
- Preserve the existing authorization rules for shared or destructive changes. Clean up dependent objects first, restore temporary settings and verify each result. Let Kubernetes reclaim Kubernetes-owned storage. Report sanitized aliases, method, outcome, verification and remaining cleanup using `--manual reporting`.
