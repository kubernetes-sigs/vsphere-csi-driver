## Manage storage policies through SPBM

Use this for policy inventory, creation, updates, placement checks or cleanup, including prerequisites discovered during provisioning. SPBM manages the policy definition. Assignment and quotas belong to `--manual namespace`. Changing a volume's backing policy belongs to `--manual cns-api`. For a CSI policy change, drive the PVC workflow.

### Connect and select a policy

Use the checkout's pinned govmomi module. Put the Go blocks from `--manual cns-api` in one temporary Go file and this chapter's block in a sibling file. Add a task-specific `main` and build the selected files together with `go build -mod=readonly` from the checkout. Use the shared `withVC` callback with an authorized API identity, verified TLS and bounded context. Check the VC instance UUID against the target before any write. `withVC` does not require initializing CNS.

1. In the callback use `pc, err := pbm.NewClient(ctx, vc)` with `vc *vim25.Client`. Check every error. Check profile visibility and privileges independently of appliance root and Kubernetes access.
2. Query `pc.QueryProfile(ctx, pt.PbmProfileResourceType{ResourceType: "STORAGE"}, "REQUIREMENT")`. For nonempty results use `pc.RetrieveContent(ctx, ids)` in bounded batches. Match the exact name and stable ID. `ProfileIDByName` returns the first match. A lookup error does not prove absence.
3. Reuse an existing compatible policy when creation is incidental. If creation is under test, use a unique run name, confirm absence and record the request privately before submitting. Check policy rules, allocation, encryption, placement, datastore accessibility and each required zone. Use a disposable policy for rule changes.

### Tag-based policy example

For existing datastore tags verify the category, tag and association. To create a test tag, use the authenticated REST client from `--manual namespace` and `tags.NewManager(rc)` from `github.com/vmware/govmomi/vapi/tags`. With approved inventory changes call `CreateCategory(ctx, &tags.Category{Name: category, Cardinality: "MULTIPLE", AssociableTypes: []string{"Datastore"}})` and `CreateTag(ctx, &tags.Tag{Name: tag, CategoryID: categoryID})`. Save the returned IDs separately. Attach with `AttachTag(ctx, tagID, ds)` on the verified datastore object, then check `ListAttachedTags(ctx, ds)`. The PBM rule uses **names**. Avoid commas in the tag name because the SDK splits sets on commas.

```go
package main

import (
	"context"
	"errors"
	"strings"

	"github.com/vmware/govmomi/pbm"
	pt "github.com/vmware/govmomi/pbm/types"
	vt "github.com/vmware/govmomi/vim25/types"
)

func tagSpec(name, category, tag string) (*pt.PbmCapabilityProfileCreateSpec, error) {
	if name == "" || category == "" || tag == "" || strings.Contains(tag, ",") {
		return nil, errors.New("expected one tag and a named profile and category")
	}
	rule := pbm.Capability{
		ID: category, Namespace: "http://www.vmware.com/storage/tag",
		PropertyList: []pbm.Property{{
			ID:    "com.vmware.storage.tag." + category + ".property",
			Value: tag, DataType: "set",
		}},
	}
	return pbm.CreateCapabilityProfileSpec(pbm.CapabilityProfileCreateSpec{
		Name: name, Category: "REQUIREMENT", SubProfileName: "placement",
		CapabilityList: []pbm.Capability{rule},
	})
}

func checkPlacement(ctx context.Context, pc *pbm.Client, id pt.PbmProfileId, ds vt.ManagedObjectReference) error {
	if id.UniqueId == "" || ds.Type != "Datastore" || ds.Value == "" {
		return errors.New("missing policy or datastore")
	}
	hubs := []pt.PbmPlacementHub{{HubType: ds.Type, HubId: ds.Value}}
	req := &pt.PbmPlacementCapabilityProfileRequirement{ProfileId: id}
	results, err := pc.CheckRequirements(ctx, hubs, nil, []pt.BasePbmPlacementRequirement{req})
	if err != nil {
		return err
	}
	matches := 0
	for _, r := range results {
		if r.Hub.HubType != ds.Type || r.Hub.HubId != ds.Value {
			continue
		}
		matches++
		if len(r.Error) != 0 || len(r.Warning) != 0 {
			return errors.New("inspect placement errors or warnings before using target")
		}
	}
	if matches != 1 {
		return errors.New("missing or ambiguous placement result")
	}
	return nil
}

func createPolicy(ctx context.Context, pc *pbm.Client, spec pt.PbmCapabilityProfileCreateSpec,
	save func(string) error) (*pt.PbmProfileId, error) {
	if save == nil {
		return nil, errors.New("missing policy journal")
	}
	id, err := pc.CreateProfile(ctx, spec)
	if err != nil {
		return id, err
	}
	if id == nil || id.UniqueId == "" {
		return id, errors.New("missing created policy ID")
	}
	if err := save(id.UniqueId); err != nil {
		return id, err
	}
	got, err := pc.RetrieveContent(ctx, []pt.PbmProfileId{*id})
	if err != nil {
		return id, err
	}
	if len(got) != 1 {
		return id, errors.New("expected one profile")
	}
	p, ok := got[0].(*pt.PbmCapabilityProfile)
	if !ok || p == nil || p.Name != spec.Name || p.ProfileId.UniqueId != id.UniqueId ||
		p.ProfileCategory != spec.Category || p.Constraints == nil {
		return id, errors.New("unexpected profile readback")
	}
	return id, nil
}
```

Call `spec, err := tagSpec(name, category, tag)`, then `id, err := createPolicy(ctx, pc, *spec, save)`. Supply a private journal writer for `save`. Retain any ID even on error. Compare the returned policy's actual constraints to the intended rules, including category and tag. Run `checkPlacement(ctx, pc, *id, ds.Reference())` on each target. Inspect warnings separately from definitive incompatibility. Confirm actual provisioning, backing policy ID and compliance in CNS when the scenario requires them.

### Other operations and recovery

- For VMFS allocation, vSAN Direct or combined rules inspect `tests/e2e/storage_policy_utils.go` and the matching SDK types. Use `FetchCapabilityMetadata` to verify rule IDs, types and allowed values. For another method inspect `go doc github.com/vmware/govmomi/pbm.Client`, its implementation, PBM types and tests. Compile a typed call and verify the resulting profile or placement.
- For an authorized update, read the original profile by ID, check generation and associations, save the complete mutable fields, and construct `pt.PbmCapabilityProfileUpdateSpec{Name: name, Description: description, Constraints: constraints}` preserving unrelated rules. Call `pc.UpdateProfile(ctx, id, update)` with a value ID. Re-read, compare the rules and recheck placement. An update can affect all consumers.
- On lost response, reconcile by ID or compare pre-run inventory, unique name, creator, creation time and rules. Retry reads for propagation. Never duplicate a create after an ambiguous write. On incompatibility inspect the target hub, tag attachment, policy rules and zone requirements. Keep the requested semantics when choosing another eligible datastore.
- Restore changed assignments and wait for consumers to release the policy. Check namespace references and `QueryAssociatedEntities`. For an unused, run-owned profile call `out, err := pc.DeleteProfile(ctx, []pt.PbmProfileId{id})`. Check the error and every outcome's `Fault`, then confirm the ID is absent in a successful inventory query. Never remove a default or shared profile. For temporary updates restore only if current state still matches the run's change.
- Detach only associations the run added with `DetachTag`. Check `ListAttachedObjects`, then `DeleteTag(ctx, &tags.Tag{ID: tagID})` and `DeleteCategory(ctx, &tags.Category{ID: categoryID})` for run-owned, unreferenced objects. Verify each removal. Keep dependencies intact when ownership is unclear.
