/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cnsregistervolume

import (
	"testing"

	apitypes "k8s.io/apimachinery/pkg/types"
)

// Two spellings of one volume ID must share one restore lock, or two restores of the same volume
// could run at the same time.
func TestRestoreLockIgnoresCase(t *testing.T) {
	lower := "a1b2c3d4-0000-4000-8000-0123456789ab"
	upper := "A1B2C3D4-0000-4000-8000-0123456789AB"
	first, second := apitypes.UID("uid-1"), apitypes.UID("uid-2")

	if ok, _ := tryLockRestore(upper, first); !ok {
		t.Fatal("first lock was refused")
	}
	defer unlockRestore(lower, first)

	ok, holder := tryLockRestore(lower, second)
	if ok || holder != first {
		t.Fatalf("second spelling got ok=%v holder=%q; want it refused and held by %q", ok, holder, first)
	}

	unlockRestore(lower, first)
	if ok, _ := tryLockRestore(upper, second); !ok {
		t.Fatal("lock was not released through the other spelling")
	}
	unlockRestore(upper, second)
}
