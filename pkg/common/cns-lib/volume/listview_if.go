package volume

import (
	"context"

	"github.com/vmware/govmomi/vim25/types"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
)

// ListViewIf provides methods to start and modify a listView object to monitor CNS tasks.
// NewListViewImpl satisfies ListViewIf and should be initialized to use the interface methods
type ListViewIf interface {
	// AddTask adds task to listView and the internal map
	AddTask(ctx context.Context, taskMoRef types.ManagedObjectReference, ch chan TaskResult) error
	// RemoveTask removes task from listview and the internal map
	RemoveTask(ctx context.Context, taskMoRef types.ManagedObjectReference) error
	// ResetVirtualCenter points the listview at a new VC object after a configuration reload.
	// When the new object is a different instance (the reload reconnected), the listview
	// object and property collector, which belong to the old instance's session, are moved to
	// the new session together with every pending task, so operations waiting on a CNS task
	// keep their result when the old session is logged out. If the move fails, the listview
	// is rebuilt on the new instance instead and pending tasks fail with ErrTaskMonitoring.
	// use case: ReloadConfiguration
	ResetVirtualCenter(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter)
	// MarkTaskForDeletion marks a given task MoRef for deletion by a cleanup goroutine
	// use case: failure to remove task due to a vc issue
	MarkTaskForDeletion(ctx context.Context, taskMoRef types.ManagedObjectReference) error
	// IsListViewReady returns the status of the listview + property collector mechanism
	IsListViewReady() bool
	// SetListViewNotReady explicitly states the listview state as not ready
	// use case: unit tests
	SetListViewNotReady(ctx context.Context)
}
