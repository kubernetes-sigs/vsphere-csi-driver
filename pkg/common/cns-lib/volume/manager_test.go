package volume

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/cns"
	cnsmethods "github.com/vmware/govmomi/cns/methods"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/task"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	vim25types "github.com/vmware/govmomi/vim25/types"
	"github.com/vmware/govmomi/vslm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const createVolumeTaskTimeout = 3 * time.Second

// TestMain stubs out ConnectVslmHook so unit tests can use an empty
// cnsvsphere.VirtualCenter without trying to dial a real vCenter.
func TestMain(m *testing.M) {
	ConnectVslmHook = func(ctx context.Context, vc *cnsvsphere.VirtualCenter) error { return nil }
	os.Exit(m.Run())
}

func TestWaitForResultOrTimeoutFail(t *testing.T) {
	// slow task times out and fails
	ctx, cancelFunc := context.WithTimeout(context.TODO(), createVolumeTaskTimeout)
	defer cancelFunc()
	ch := make(chan TaskResult)
	go performSlowTask(ch, 5*time.Second)
	taskMoRef := vim25types.ManagedObjectReference{
		Type:  "Task",
		Value: "task-42",
	}
	taskInfo, err := waitForResultOrTimeout(ctx, taskMoRef, ch)
	assert.Error(t, err)
	var expectedTaskInfo *vim25types.TaskInfo
	assert.Equal(t, expectedTaskInfo, taskInfo)
}

func TestWaitForResultOrTimeoutPass(t *testing.T) {
	// task within timeout succeeds
	ctx, cancelFunc := context.WithTimeout(context.TODO(), createVolumeTaskTimeout)
	defer cancelFunc()
	ch := make(chan TaskResult)
	go performSlowTask(ch, 1*time.Second)
	taskMoRef := vim25types.ManagedObjectReference{
		Type:  "Task",
		Value: "task-42",
	}
	taskInfo, err := waitForResultOrTimeout(ctx, taskMoRef, ch)
	assert.NoError(t, err)
	expectedTaskInfo := &vim25types.TaskInfo{State: vim25types.TaskInfoStateSuccess}
	assert.Equal(t, expectedTaskInfo, taskInfo)
}

func performSlowTask(ch chan TaskResult, delay time.Duration) {
	time.Sleep(delay)
	ch <- TaskResult{
		TaskInfo: &vim25types.TaskInfo{State: vim25types.TaskInfoStateSuccess},
		Err:      nil,
	}
}

// Test CnsFault with NotSupported fault cause detection
func TestCnsFaultNotSupportedDetection(t *testing.T) {
	tests := []struct {
		name               string
		fault              vim25types.BaseMethodFault
		expectCnsFault     bool
		expectNotSupported bool
		expectedMessage    string
	}{
		{
			name: "CnsFault with NotSupported cause",
			fault: &cnstypes.CnsFault{
				MethodFault: vim25types.MethodFault{
					FaultCause: &vim25types.LocalizedMethodFault{
						LocalizedMessage: "The operation is not supported on the object.",
						Fault: &vim25types.NotSupported{
							RuntimeFault: vim25types.RuntimeFault{
								MethodFault: vim25types.MethodFault{
									FaultMessage: []vim25types.LocalizableMessage{
										{
											Message: "Attaching mutually shared fcd disks to same VM is not supported.",
										},
									},
								},
							},
						},
					},
				},
				Reason: "VSLM task failed",
			},
			expectCnsFault:     true,
			expectNotSupported: true,
			expectedMessage:    "Attaching mutually shared fcd disks to same VM is not supported.",
		},
		{
			name: "CnsFault with NotSupported cause - multiple messages",
			fault: &cnstypes.CnsFault{
				MethodFault: vim25types.MethodFault{
					FaultCause: &vim25types.LocalizedMethodFault{
						LocalizedMessage: "The operation is not supported on the object.",
						Fault: &vim25types.NotSupported{
							RuntimeFault: vim25types.RuntimeFault{
								MethodFault: vim25types.MethodFault{
									FaultMessage: []vim25types.LocalizableMessage{
										{
											Message: "First error message.",
										},
										{
											Message: "Second error message.",
										},
									},
								},
							},
						},
					},
				},
				Reason: "VSLM task failed",
			},
			expectCnsFault:     true,
			expectNotSupported: true,
			expectedMessage:    "First error message. - Second error message.",
		},
		{
			name: "CnsFault without NotSupported cause",
			fault: &cnstypes.CnsFault{
				MethodFault: vim25types.MethodFault{
					FaultMessage: []vim25types.LocalizableMessage{
						{Message: "Some other error"},
					},
				},
				Reason: "VSLM task failed",
			},
			expectCnsFault:     true,
			expectNotSupported: false,
		},
		{
			name: "Non-CnsFault",
			fault: &vim25types.MethodFault{
				FaultMessage: []vim25types.LocalizableMessage{
					{Message: "Generic fault"},
				},
			},
			expectCnsFault:     false,
			expectNotSupported: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Test type assertions that would be used in the AttachVolume function
			cnsFault, isCnsFault := tt.fault.(*cnstypes.CnsFault)
			assert.Equal(t, tt.expectCnsFault, isCnsFault)

			if isCnsFault && cnsFault.FaultCause != nil {
				notSupportedFault, isNotSupportedFault := cnsFault.FaultCause.Fault.(*vim25types.NotSupported)
				assert.Equal(t, tt.expectNotSupported, isNotSupportedFault)

				if isNotSupportedFault && tt.expectedMessage != "" {
					// Test message extraction logic - only extract from FaultMessage array
					var errorMessages []string
					for _, faultMsg := range notSupportedFault.FaultMessage {
						if faultMsg.Message != "" {
							errorMessages = append(errorMessages, faultMsg.Message)
						}
					}

					if len(errorMessages) > 0 {
						extractedMessage := strings.Join(errorMessages, " - ")
						assert.Equal(t, tt.expectedMessage, extractedMessage)
					}
				}
			}
		})
	}
}

// TestAttachVolumeFaultHandling tests that AttachVolume correctly handles faults,
// including unknown fault types that govmomi cannot deserialize.
func TestAttachVolumeFaultHandling(t *testing.T) {
	tests := []struct {
		name                   string
		volumeOperationResult  *cnstypes.CnsVolumeOperationResult
		expectFaultHandled     bool
		expectSpecificHandling bool
		faultDescription       string
	}{
		{
			name: "Known fault - ResourceInUse",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-1"},
				Fault: &vim25types.LocalizedMethodFault{
					LocalizedMessage: "Resource is in use",
					Fault: &vim25types.ResourceInUse{
						Type: "Disk",
						Name: "test-disk",
					},
				},
			},
			expectFaultHandled:     true,
			expectSpecificHandling: true,
			faultDescription:       "ResourceInUse fault with Fault.Fault populated",
		},
		{
			name: "Known fault - CnsFault with NotSupported cause",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-2"},
				Fault: &vim25types.LocalizedMethodFault{
					LocalizedMessage: "Operation not supported",
					Fault: &cnstypes.CnsFault{
						MethodFault: vim25types.MethodFault{
							FaultCause: &vim25types.LocalizedMethodFault{
								Fault: &vim25types.NotSupported{},
							},
						},
						Reason: "Not supported",
					},
				},
			},
			expectFaultHandled:     true,
			expectSpecificHandling: true,
			faultDescription:       "CnsFault with NotSupported cause",
		},
		{
			name: "Unknown fault - Fault.Fault is nil (e.g., CnsNotRegisteredFault)",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-3"},
				Fault: &vim25types.LocalizedMethodFault{
					LocalizedMessage: "The input volume is not registered as a CNS volume",
					// Fault field is nil because govmomi doesn't recognize CnsNotRegisteredFault
					Fault: nil,
				},
			},
			expectFaultHandled:     true,
			expectSpecificHandling: false,
			faultDescription:       "Unknown fault type with Fault.Fault nil (simulates CnsNotRegisteredFault)",
		},
		{
			name: "Generic CnsFault",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-4"},
				Fault: &vim25types.LocalizedMethodFault{
					LocalizedMessage: "Generic CNS fault",
					Fault: &cnstypes.CnsFault{
						Reason: "Generic error",
					},
				},
			},
			expectFaultHandled:     true,
			expectSpecificHandling: false,
			faultDescription:       "Generic CnsFault without special handling",
		},
		{
			name: "No fault",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-5"},
				Fault:    nil,
			},
			expectFaultHandled:     false,
			expectSpecificHandling: false,
			faultDescription:       "No fault present",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Test the fault handling logic structure that AttachVolume uses
			if tt.volumeOperationResult.Fault != nil {
				// This should handle ALL faults, including unknown ones
				assert.True(t, tt.expectFaultHandled, "Fault should be detected: %s", tt.faultDescription)

				// Test nested handling for known fault types
				if tt.volumeOperationResult.Fault.Fault != nil {
					// Can perform specific type assertions here
					_, isResourceInUse := tt.volumeOperationResult.Fault.Fault.(*vim25types.ResourceInUse)
					_, isCnsFault := tt.volumeOperationResult.Fault.Fault.(*cnstypes.CnsFault)

					hasSpecificHandling := isResourceInUse || isCnsFault
					if tt.expectSpecificHandling {
						assert.True(t, hasSpecificHandling, "Should have specific fault handling")
					}
				} else {
					// Unknown fault types will have Fault.Fault == nil
					// These should still be caught by the outer check
					assert.False(t, tt.expectSpecificHandling, "Unknown faults should not have specific handling")
				}
			} else {
				assert.False(t, tt.expectFaultHandled, "No fault should be detected")
			}
		})
	}
}

// TestIsCnsNotRegisteredFault tests the IsCnsNotRegisteredFault helper function
// that detects CnsNotRegisteredFault from CNS operations.
func TestIsCnsNotRegisteredFault(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())

	tests := []struct {
		name     string
		fault    *vim25types.LocalizedMethodFault
		expected bool
	}{
		{
			name:     "nil fault",
			fault:    nil,
			expected: false,
		},
		{
			name: "fault with nil Fault field",
			fault: &vim25types.LocalizedMethodFault{
				LocalizedMessage: "Some error",
				Fault:            nil,
			},
			expected: false,
		},
		{
			name: "CnsNotRegisteredFault",
			fault: &vim25types.LocalizedMethodFault{
				LocalizedMessage: "The input volume is not registered as a CNS volume",
				Fault:            &cnstypes.CnsNotRegisteredFault{},
			},
			expected: true,
		},
		{
			name: "CnsFault (not CnsNotRegisteredFault)",
			fault: &vim25types.LocalizedMethodFault{
				LocalizedMessage: "Generic CNS fault",
				Fault: &cnstypes.CnsFault{
					Reason: "Generic error",
				},
			},
			expected: false,
		},
		{
			name: "ResourceInUse fault",
			fault: &vim25types.LocalizedMethodFault{
				LocalizedMessage: "Resource is in use",
				Fault: &vim25types.ResourceInUse{
					Type: "Disk",
					Name: "test-disk",
				},
			},
			expected: false,
		},
		{
			name: "NotSupported fault",
			fault: &vim25types.LocalizedMethodFault{
				LocalizedMessage: "Operation not supported",
				Fault:            &vim25types.NotSupported{},
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsCnsNotRegisteredFault(ctx, tt.fault)
			assert.Equal(t, tt.expected, result,
				"IsCnsNotRegisteredFault(%v) = %v, expected %v", tt.fault, result, tt.expected)
		})
	}
}

// TestIsCnsVolumeAlreadyExistsFault tests the IsCnsVolumeAlreadyExistsFault helper function
// that checks if a fault type indicates the volume already exists in CNS.
func TestIsCnsVolumeAlreadyExistsFault(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())

	tests := []struct {
		name      string
		faultType string
		expected  bool
	}{
		{
			name:      "CnsVolumeAlreadyExistsFault",
			faultType: "vim.fault.CnsVolumeAlreadyExistsFault",
			expected:  true,
		},
		{
			name:      "empty fault type",
			faultType: "",
			expected:  false,
		},
		{
			name:      "CnsFault",
			faultType: "vim.fault.CnsFault",
			expected:  false,
		},
		{
			name:      "NotSupported",
			faultType: "vim25:NotSupported",
			expected:  false,
		},
		{
			name:      "partial match - should not match",
			faultType: "CnsVolumeAlreadyExistsFault",
			expected:  false,
		},
		{
			name:      "case sensitive - lowercase should not match",
			faultType: "vim.fault.cnsvolumealreadyexistsfault",
			expected:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsCnsVolumeAlreadyExistsFault(ctx, tt.faultType)
			assert.Equal(t, tt.expected, result,
				"IsCnsVolumeAlreadyExistsFault(%q) = %v, expected %v", tt.faultType, result, tt.expected)
		})
	}
}

// TestCnsNotRegisteredFaultHandlingScenarios tests the scenarios where
// CnsNotRegisteredFault should trigger re-registration of the volume.
func TestCnsNotRegisteredFaultHandlingScenarios(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())

	tests := []struct {
		name                       string
		volumeOperationResult      *cnstypes.CnsVolumeOperationResult
		expectReRegistrationNeeded bool
		description                string
	}{
		{
			name: "CnsNotRegisteredFault should trigger re-registration",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-1"},
				Fault: &vim25types.LocalizedMethodFault{
					LocalizedMessage: "The input volume is not registered as a CNS volume",
					Fault:            &cnstypes.CnsNotRegisteredFault{},
				},
			},
			expectReRegistrationNeeded: true,
			description:                "Volume not registered in CNS should trigger re-registration",
		},
		{
			name: "CnsFault should not trigger re-registration",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-2"},
				Fault: &vim25types.LocalizedMethodFault{
					LocalizedMessage: "Generic CNS error",
					Fault: &cnstypes.CnsFault{
						Reason: "Some other error",
					},
				},
			},
			expectReRegistrationNeeded: false,
			description:                "Generic CnsFault should not trigger re-registration",
		},
		{
			name: "No fault should not trigger re-registration",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-3"},
				Fault:    nil,
			},
			expectReRegistrationNeeded: false,
			description:                "Successful operation should not trigger re-registration",
		},
		{
			name: "ResourceInUse should not trigger re-registration",
			volumeOperationResult: &cnstypes.CnsVolumeOperationResult{
				VolumeId: cnstypes.CnsVolumeId{Id: "test-volume-4"},
				Fault: &vim25types.LocalizedMethodFault{
					LocalizedMessage: "Resource is in use",
					Fault: &vim25types.ResourceInUse{
						Type: "Disk",
						Name: "test-disk",
					},
				},
			},
			expectReRegistrationNeeded: false,
			description:                "ResourceInUse should not trigger re-registration",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reRegistrationNeeded bool
			if tt.volumeOperationResult.Fault != nil {
				reRegistrationNeeded = IsCnsNotRegisteredFault(ctx, tt.volumeOperationResult.Fault)
			}
			assert.Equal(t, tt.expectReRegistrationNeeded, reRegistrationNeeded,
				"Test: %s - %s", tt.name, tt.description)
		})
	}
}

// TestReRegistrationIdempotency tests that re-registration handles
// CnsVolumeAlreadyExistsFault gracefully (idempotent behavior).
func TestReRegistrationIdempotency(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())

	tests := []struct {
		name                     string
		faultTypeAfterReRegister string
		expectSuccess            bool
		description              string
	}{
		{
			name:                     "Re-registration succeeds",
			faultTypeAfterReRegister: "",
			expectSuccess:            true,
			description:              "Re-registration with no fault should succeed",
		},
		{
			name:                     "Volume already exists (idempotent)",
			faultTypeAfterReRegister: "vim.fault.CnsVolumeAlreadyExistsFault",
			expectSuccess:            true,
			description:              "CnsVolumeAlreadyExistsFault should be treated as success",
		},
		{
			name:                     "Other fault during re-registration",
			faultTypeAfterReRegister: "vim.fault.CnsFault",
			expectSuccess:            false,
			description:              "Other faults should be treated as failure",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var success bool
			if tt.faultTypeAfterReRegister == "" {
				success = true
			} else if IsCnsVolumeAlreadyExistsFault(ctx, tt.faultTypeAfterReRegister) {
				// CnsVolumeAlreadyExistsFault means volume is already registered
				success = true
			} else {
				success = false
			}
			assert.Equal(t, tt.expectSuccess, success,
				"Test: %s - %s", tt.name, tt.description)
		})
	}
}

func createFCDSoapFault(fault vim25types.AnyType, msg string) error {
	f := &soap.Fault{String: msg}
	f.Detail.Fault = fault
	return soap.WrapSoapFault(f)
}

func TestTranslateCbtVslmError(t *testing.T) {
	ctx := context.Background()
	ctx = logger.NewContextWithLogger(ctx)

	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
	}{
		{
			name:     "nil error",
			err:      nil,
			wantCode: codes.OK,
		},
		{
			name:     "SOAP NotSupported",
			err:      createFCDSoapFault(vim25types.NotSupported{}, "no supporting host"),
			wantCode: codes.Internal,
		},
		{
			name: "SOAP FileFault with noTrack",
			err: createFCDSoapFault(vim25types.FileFault{
				VimFault: vim25types.VimFault{
					MethodFault: vim25types.MethodFault{
						FaultMessage: []vim25types.LocalizableMessage{
							{Key: "vim.hostd.vmsvc.cbt.noTrack"},
						},
					},
				},
			}, ""),
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "SOAP FileFault with noEpoch",
			err: createFCDSoapFault(vim25types.FileFault{
				VimFault: vim25types.VimFault{
					MethodFault: vim25types.MethodFault{
						FaultMessage: []vim25types.LocalizableMessage{
							{Key: "vim.hostd.vmsvc.cbt.noEpoch"},
						},
					},
				},
			}, ""),
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "SOAP FileFault with corrupt cannotGetChanges",
			err: createFCDSoapFault(vim25types.FileFault{
				VimFault: vim25types.VimFault{
					MethodFault: vim25types.MethodFault{
						FaultMessage: []vim25types.LocalizableMessage{
							{Key: "vim.hostd.vmsvc.cbt.cannotGetChanges", Message: "file is corrupted"},
						},
					},
				},
			}, "file is corrupted"),
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "SOAP FileFault with mismatched cannotGetChanges",
			err: createFCDSoapFault(vim25types.FileFault{
				VimFault: vim25types.VimFault{
					MethodFault: vim25types.MethodFault{
						FaultMessage: []vim25types.LocalizableMessage{
							{Key: "vim.hostd.vmsvc.cbt.cannotGetChanges"},
						},
					},
				},
			}, ""),
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "SOAP FileFault generic",
			err:      createFCDSoapFault(vim25types.FileFault{}, ""),
			wantCode: codes.Internal,
		},
		{
			name:     "SOAP SystemError",
			err:      createFCDSoapFault(vim25types.SystemError{}, ""),
			wantCode: codes.Internal,
		},
		{
			name: "SOAP InvalidArgument startOffset",
			err: createFCDSoapFault(vim25types.InvalidArgument{
				InvalidProperty: "startOffset",
			}, ""),
			wantCode: codes.OutOfRange,
		},
		{
			name: "SOAP InvalidArgument snapshotId",
			err: createFCDSoapFault(vim25types.InvalidArgument{
				InvalidProperty: "snapshotId",
			}, ""),
			wantCode: codes.NotFound,
		},
		{
			name: "SOAP InvalidArgument changeId",
			err: createFCDSoapFault(vim25types.InvalidArgument{
				InvalidProperty: "changeId",
			}, ""),
			wantCode: codes.InvalidArgument,
		},
		{
			name: "SOAP InvalidArgument deviceKey",
			err: createFCDSoapFault(vim25types.InvalidArgument{
				InvalidProperty: "deviceKey",
			}, ""),
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "SOAP NotFound",
			err:      createFCDSoapFault(vim25types.NotFound{}, ""),
			wantCode: codes.NotFound,
		},
		{
			name:     "plain error with CBT message substring",
			err:      fmt.Errorf("some inner error: vim.hostd.vmsvc.cbt.noTrack"),
			wantCode: codes.Internal,
		},
		{
			name:     "plain error with vim.fault substring",
			err:      fmt.Errorf("some inner error: vim.fault.NotFound occurred"),
			wantCode: codes.Internal,
		},
		{
			name:     "plain error generic",
			err:      fmt.Errorf("random network timeout"),
			wantCode: codes.Internal,
		},
		{
			name: "SOAP FileFault noTrack via error message substring",
			err: createFCDSoapFault(vim25types.FileFault{
				VimFault: vim25types.VimFault{MethodFault: vim25types.MethodFault{}},
			}, "vim.hostd.vmsvc.cbt.noTrack"),
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "SOAP FileFault noEpoch via error message substring",
			err: createFCDSoapFault(vim25types.FileFault{
				VimFault: vim25types.VimFault{MethodFault: vim25types.MethodFault{}},
			}, "vim.hostd.vmsvc.cbt.noEpoch"),
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "SOAP FileFault cannotGetChanges via error message substring",
			err: createFCDSoapFault(vim25types.FileFault{
				VimFault: vim25types.VimFault{MethodFault: vim25types.MethodFault{}},
			}, "vim.hostd.vmsvc.cbt.cannotGetChanges"),
			wantCode: codes.InvalidArgument,
		},
		{
			name: "SOAP InvalidArgument unknown property",
			err: createFCDSoapFault(vim25types.InvalidArgument{
				InvalidProperty: "otherProperty",
			}, ""),
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "SOAP fault type not specially handled",
			err:      createFCDSoapFault(vim25types.AlreadyExists{}, "exists"),
			wantCode: codes.Internal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := TranslateCbtVslmError(ctx, tt.err)

			if tt.err == nil {
				if err != nil {
					t.Errorf("Expected nil error, got: %v", err)
				}
				return
			}

			if status.Code(err) != tt.wantCode {
				t.Errorf("TranslateCbtVslmError() returned code %v, want %v. Error: %v",
					status.Code(err), tt.wantCode, err)
			}
		})
	}
}

func TestConnectVirtualCenter(t *testing.T) {
	ctx := context.Background()
	ctx = logger.NewContextWithLogger(ctx)

	mNil := &defaultManager{}
	_, err := mNil.connectVirtualCenter(ctx)
	assert.Error(t, err)

	mOK := withVC(&defaultManager{}, &cnsvsphere.VirtualCenter{})
	vc, err := mOK.connectVirtualCenter(ctx)
	assert.NoError(t, err)
	assert.Same(t, mOK.vc(), vc)
}

func TestQueryFCDAllocatedBlocks(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	originalAllocated, originalChanged := QueryAllocatedDiskAreasHook, QueryChangedDiskAreasHook
	t.Cleanup(func() {
		QueryAllocatedDiskAreasHook, QueryChangedDiskAreasHook = originalAllocated, originalChanged
	})

	m := withVC(&defaultManager{}, &cnsvsphere.VirtualCenter{})
	const offset = 8192
	page := &vim25types.DiskChangeInfo{
		StartOffset: offset,
		Length:      8192,
		ChangedArea: []vim25types.DiskChangeExtent{{Start: offset + 4096, Length: 4096}},
	}
	notSupported := createFCDSoapFault(vim25types.NotSupported{}, "no supporting host")
	tests := []struct {
		name      string
		nativeErr error
		wantCode  codes.Code
	}{
		{name: "not supported", nativeErr: notSupported, wantCode: codes.Unimplemented},
		{
			name: "CNS result with NotSupported cause",
			nativeErr: soap.WrapVimFault(&cnstypes.CnsFault{MethodFault: vim25types.MethodFault{
				FaultCause: &vim25types.LocalizedMethodFault{Fault: &vim25types.NotSupported{}},
			}}),
			wantCode: codes.Unimplemented,
		},
		{
			name: "CNS task with an invalid start offset",
			nativeErr: task.Error{LocalizedMethodFault: &vim25types.LocalizedMethodFault{
				Fault: &vim25types.InvalidArgument{InvalidProperty: "startOffset"},
			}},
			wantCode: codes.OutOfRange,
		},
		{
			name: "CNS result with a missing snapshot",
			nativeErr: fmt.Errorf("snapshot was deleted: %w", soap.WrapVimFault(&cnstypes.CnsSnapshotNotFoundFault{
				VolumeId:   cnstypes.CnsVolumeId{Id: "vol"},
				SnapshotId: cnstypes.CnsSnapshotId{Id: "snap"},
			})),
			wantCode: codes.NotFound,
		},
		{name: "native success"},
		{name: "method not found", nativeErr: createFCDSoapFault(vim25types.MethodNotFound{}, ""),
			wantCode: codes.Internal},
		{name: "transport error", nativeErr: fmt.Errorf("connection closed: NotSupported"),
			wantCode: codes.Internal},
		{name: "other SOAP fault", nativeErr: createFCDSoapFault(vim25types.NotFound{}, "NotSupported"),
			wantCode: codes.NotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nativeCalls := 0
			QueryAllocatedDiskAreasHook = func(_ context.Context, vc *cnsvsphere.VirtualCenter,
				vol cnstypes.CnsVolumeId, snap cnstypes.CnsSnapshotId, start int64) (*vim25types.DiskChangeInfo, error) {
				nativeCalls++
				assert.Same(t, m.vc(), vc)
				assert.Equal(t, cnstypes.CnsVolumeId{Id: "vol"}, vol)
				assert.Equal(t, cnstypes.CnsSnapshotId{Id: "snap"}, snap)
				assert.Equal(t, int64(offset), start)
				return page, tt.nativeErr
			}
			QueryChangedDiskAreasHook = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
				_, _ vim25types.ID, _ int64, _ string) (*vim25types.DiskChangeInfo, error) {
				t.Fatal("allocated-area lookup called QueryChangedDiskAreas")
				return nil, nil
			}

			areas, next, err := m.QueryFCDAllocatedBlocks(ctx, "vol", "snap", offset)
			assert.Equal(t, 1, nativeCalls)
			require.Equal(t, tt.wantCode, status.Code(err), "query error: %v", err)
			if err == nil {
				assert.Equal(t, []DiskArea{{Offset: offset + 4096, Length: 4096}}, areas)
				assert.Equal(t, uint64(offset+8192), next)
			} else {
				assert.Empty(t, areas)
				assert.Zero(t, next)
			}
		})
	}

	mNil := &defaultManager{}
	_, _, err := mNil.QueryFCDAllocatedBlocks(ctx, "vol", "snap", offset)
	require.Error(t, err)
}

type allocatedDiskAreasSimulator struct {
	vim25types.ManagedObjectReference
	result    *cnstypes.CnsQueryAllocatedDiskAreasResult
	taskFault vim25types.BaseMethodFault
}

func (s *allocatedDiskAreasSimulator) CnsQueryAllocatedDiskAreas(ctx *simulator.Context,
	_ *cnstypes.CnsQueryAllocatedDiskAreas) soap.HasFault {
	task := simulator.CreateTask(s, "CnsQueryAllocatedDiskAreas",
		func(*simulator.Task) (vim25types.AnyType, vim25types.BaseMethodFault) {
			if s.taskFault != nil {
				return nil, s.taskFault
			}
			return &cnstypes.CnsVolumeOperationBatchResult{
				VolumeResults: []cnstypes.BaseCnsVolumeOperationResult{s.result},
			}, nil
		})
	return &cnsmethods.CnsQueryAllocatedDiskAreasBody{
		Res: &cnstypes.CnsQueryAllocatedDiskAreasResponse{Returnval: task.Run(ctx)},
	}
}

func TestQueryFCDAllocatedBlocksTask(t *testing.T) {
	const offset = 8192
	tests := []struct {
		name      string
		result    *cnstypes.CnsQueryAllocatedDiskAreasResult
		taskFault vim25types.BaseMethodFault
		wantCode  codes.Code
	}{
		{
			name: "successful result",
			result: &cnstypes.CnsQueryAllocatedDiskAreasResult{
				DiskChangeInfo: &vim25types.DiskChangeInfo{
					StartOffset: offset,
					Length:      8192,
					ChangedArea: []vim25types.DiskChangeExtent{{Start: offset + 4096, Length: 4096}},
				},
			},
			wantCode: codes.OK,
		},
		{
			name: "result with NotSupported cause",
			result: &cnstypes.CnsQueryAllocatedDiskAreasResult{
				CnsVolumeOperationResult: cnstypes.CnsVolumeOperationResult{
					Fault: &vim25types.LocalizedMethodFault{
						LocalizedMessage: "no supporting host",
						Fault: &cnstypes.CnsFault{MethodFault: vim25types.MethodFault{
							FaultCause: &vim25types.LocalizedMethodFault{Fault: &vim25types.NotSupported{}},
						}},
					},
				},
			},
			wantCode: codes.Unimplemented,
		},
		{
			name:      "task fails with NotSupported",
			taskFault: &vim25types.NotSupported{},
			wantCode:  codes.Unimplemented,
		},
		{
			name:      "task fails with invalid start offset",
			taskFault: &vim25types.InvalidArgument{InvalidProperty: "startOffset"},
			wantCode:  codes.OutOfRange,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			registry := simulator.NewRegistry()
			registry.Namespace = cns.Namespace
			registry.Path = cns.Path
			registry.Put(&allocatedDiskAreasSimulator{
				ManagedObjectReference: cns.CnsVolumeManagerInstance,
				result:                 tt.result,
				taskFault:              tt.taskFault,
			})
			vc := newSimulatorVirtualCenter(t, registry)
			m := withVC(&defaultManager{}, vc)

			areas, next, err := m.QueryFCDAllocatedBlocks(t.Context(), "vol", "snap", offset)
			require.Equal(t, tt.wantCode, status.Code(err), "query error: %v", err)
			if tt.wantCode == codes.OK {
				assert.Equal(t, []DiskArea{{Offset: offset + 4096, Length: 4096}}, areas)
				assert.Equal(t, uint64(offset+8192), next)
			} else {
				assert.Empty(t, areas)
				assert.Zero(t, next)
			}
		})
	}
}

func TestQueryFCDChangedBlocks(t *testing.T) {
	ctx := context.Background()
	ctx = logger.NewContextWithLogger(ctx)

	orig := QueryChangedDiskAreasHook
	defer func() { QueryChangedDiskAreasHook = orig }()

	m := withVC(&defaultManager{}, &cnsvsphere.VirtualCenter{})

	QueryChangedDiskAreasHook = func(
		ctx context.Context,
		vcenter *cnsvsphere.VirtualCenter,
		volumeID, snapshotID vim25types.ID,
		startingOffset int64,
		changeID string,
	) (*vim25types.DiskChangeInfo, error) {
		assert.Equal(t, "base-cid", changeID)
		return &vim25types.DiskChangeInfo{
			StartOffset: 0,
			Length:      300,
			ChangedArea: []vim25types.DiskChangeExtent{{Start: 100, Length: 200}},
		}, nil
	}
	areas, next, err := m.QueryFCDChangedBlocks(ctx, "vol", "tgt", "base-cid", 0)
	assert.NoError(t, err)
	assert.Len(t, areas, 1)
	assert.Equal(t, uint64(300), next)

	QueryChangedDiskAreasHook = func(
		ctx context.Context,
		vcenter *cnsvsphere.VirtualCenter,
		volumeID, snapshotID vim25types.ID,
		startingOffset int64,
		changeID string,
	) (*vim25types.DiskChangeInfo, error) {
		return &vim25types.DiskChangeInfo{
			StartOffset: 0,
			Length:      1024,
			ChangedArea: []vim25types.DiskChangeExtent{
				{Start: 0, Length: 512},
				{Start: 512, Length: 512},
			},
		}, nil
	}
	areas, next, err = m.QueryFCDChangedBlocks(ctx, "vol", "tgt", "cid", 0)
	assert.NoError(t, err)
	assert.Len(t, areas, 2)
	assert.Equal(t, uint64(1024), next)

	QueryChangedDiskAreasHook = func(
		ctx context.Context,
		vcenter *cnsvsphere.VirtualCenter,
		volumeID, snapshotID vim25types.ID,
		startingOffset int64,
		changeID string,
	) (*vim25types.DiskChangeInfo, error) {
		return nil, createFCDSoapFault(&vim25types.InvalidArgument{InvalidProperty: "snapshotId"}, "")
	}
	_, _, err = m.QueryFCDChangedBlocks(ctx, "vol", "tgt", "cid", 0)
	assert.Error(t, err)

	mNil := &defaultManager{}
	_, _, err = mNil.QueryFCDChangedBlocks(ctx, "v", "t", "c", 0)
	assert.Error(t, err)

	QueryChangedDiskAreasHook = func(
		ctx context.Context,
		vcenter *cnsvsphere.VirtualCenter,
		volumeID, snapshotID vim25types.ID,
		startingOffset int64,
		changeID string,
	) (*vim25types.DiskChangeInfo, error) {
		return &vim25types.DiskChangeInfo{
			StartOffset: 0,
			Length:      500,
			ChangedArea: []vim25types.DiskChangeExtent{
				{Start: 0, Length: 100},
				{Start: 200, Length: 100},
				{Start: 400, Length: 100},
			},
		}, nil
	}
	areas, next, err = m.QueryFCDChangedBlocks(ctx, "vol", "tgt", "cid", 0)
	assert.NoError(t, err)
	assert.Len(t, areas, 3)
	assert.Equal(t, uint64(500), next)
}

func TestRunQueryChangedDiskAreasViaVslmNilClient(t *testing.T) {
	ctx := context.Background()
	_, err := runQueryChangedDiskAreasViaVslm(ctx, nil, vim25types.ID{Id: "v"}, vim25types.ID{Id: "s"}, 0, "*")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "vim25 client is nil")
}

func TestRunRetrieveSnapshotDetailsViaVslmNilClient(t *testing.T) {
	ctx := context.Background()
	_, err := runRetrieveSnapshotDetailsViaVslm(ctx, nil, vim25types.ID{Id: "v"}, vim25types.ID{Id: "s"})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "vim25 client is nil")
}

func TestRunQueryChangedDiskAreasViaVslmNewClientError(t *testing.T) {
	orig := vslmNewClientFunc
	defer func() { vslmNewClientFunc = orig }()
	vslmNewClientFunc = func(ctx context.Context, c *vim25.Client) (*vslm.Client, error) {
		return nil, fmt.Errorf("injected vslm failure")
	}
	ctx := context.Background()
	_, err := runQueryChangedDiskAreasViaVslm(ctx, &vim25.Client{}, vim25types.ID{Id: "v"}, vim25types.ID{Id: "s"}, 0, "*")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to create VSLM client")
}

func TestRunRetrieveSnapshotDetailsViaVslmNewClientError(t *testing.T) {
	orig := vslmNewClientFunc
	defer func() { vslmNewClientFunc = orig }()
	vslmNewClientFunc = func(ctx context.Context, c *vim25.Client) (*vslm.Client, error) {
		return nil, fmt.Errorf("injected vslm failure")
	}
	ctx := context.Background()
	_, err := runRetrieveSnapshotDetailsViaVslm(ctx, &vim25.Client{}, vim25types.ID{Id: "v"}, vim25types.ID{Id: "s"})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to create VSLM client")
}

func TestDefaultVslmHooksDisconnectedVC(t *testing.T) {
	ctx := context.Background()
	_, err := defaultQueryChangedDiskAreasHook(ctx, nil, vim25types.ID{}, vim25types.ID{}, 0, "*")
	assert.Error(t, err)
	_, err = defaultQueryChangedDiskAreasHook(ctx, &cnsvsphere.VirtualCenter{}, vim25types.ID{}, vim25types.ID{}, 0, "*")
	assert.Error(t, err)

	_, err = defaultRetrieveSnapshotDetailsHook(ctx, nil, vim25types.ID{}, vim25types.ID{})
	assert.Error(t, err)
	_, err = defaultRetrieveSnapshotDetailsHook(ctx, &cnsvsphere.VirtualCenter{}, vim25types.ID{}, vim25types.ID{})
	assert.Error(t, err)
}

// TestClearExpiredTaskInfoObjects verifies that expired entries are removed
// from volumeTaskMap and snapshotTaskMap while unexpired ones are kept, and
// that cleanup is safe to run concurrently with map writers and readers
// (run with -race to detect unsynchronized access).
func TestClearExpiredTaskInfoObjects(t *testing.T) {
	ctx := context.Background()
	// Initialize the singleton logger up front so its lazy initialization
	// does not race between the goroutines below.
	_ = logger.GetLoggerWithNoContext()
	func() {
		volumeTaskMapLock.Lock()
		defer volumeTaskMapLock.Unlock()
		volumeTaskMap = make(map[string]*createVolumeTaskDetails)
		volumeTaskMap["expired-vol"] = &createVolumeTaskDetails{expirationTime: time.Now().Add(-time.Minute)}
		volumeTaskMap["live-vol"] = &createVolumeTaskDetails{expirationTime: time.Now().Add(time.Hour)}
	}()
	func() {
		snapshotTaskMapLock.Lock()
		defer snapshotTaskMapLock.Unlock()
		snapshotTaskMap = make(map[string]*createSnapshotTaskDetails)
		snapshotTaskMap["expired-snap"] = &createSnapshotTaskDetails{
			createVolumeTaskDetails{expirationTime: time.Now().Add(-time.Minute)}}
		snapshotTaskMap["live-snap"] = &createSnapshotTaskDetails{
			createVolumeTaskDetails{expirationTime: time.Now().Add(time.Hour)}}
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			func() {
				volumeTaskMapLock.Lock()
				defer volumeTaskMapLock.Unlock()
				volumeTaskMap[fmt.Sprintf("vol-%d", i)] = &createVolumeTaskDetails{
					expirationTime: time.Now().Add(time.Hour)}
			}()
			func() {
				snapshotTaskMapLock.Lock()
				defer snapshotTaskMapLock.Unlock()
				snapshotTaskMap[fmt.Sprintf("snap-%d", i)] = &createSnapshotTaskDetails{
					createVolumeTaskDetails{expirationTime: time.Now().Add(time.Hour)}}
			}()
			_ = getPendingCreateVolumeTaskFromMap(ctx, "live-vol")
			_ = getPendingCreateSnapshotTaskFromMap(ctx, "live-snap")
		}
	}()
	for i := 0; i < 100; i++ {
		clearExpiredTaskInfoObjects()
	}
	<-done

	volumeTaskMapLock.Lock()
	_, expiredVol := volumeTaskMap["expired-vol"]
	_, liveVol := volumeTaskMap["live-vol"]
	volumeTaskMapLock.Unlock()
	snapshotTaskMapLock.Lock()
	_, expiredSnap := snapshotTaskMap["expired-snap"]
	_, liveSnap := snapshotTaskMap["live-snap"]
	snapshotTaskMapLock.Unlock()

	assert.False(t, expiredVol, "expired volume task should have been removed")
	assert.True(t, liveVol, "unexpired volume task should be kept")
	assert.False(t, expiredSnap, "expired snapshot task should have been removed")
	assert.True(t, liveSnap, "unexpired snapshot task should be kept")
}
