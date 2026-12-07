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

// Package testcreds supplies credentials that e2e tests need at run time, so that none are
// committed to the repository.
package testcreds

import (
	"crypto/rand"
	"os"
	"strings"
	"sync"
)

// EnvVMServiceVMPassword names the environment variable that, when set, overrides the password
// given to the "worker" user of VM Service test VMs.
const EnvVMServiceVMPassword = "VMSVC_VM_PASSWORD"

// VMServiceVMPassword returns the password for the "worker" user that VM Service test VMs are
// bootstrapped with through cloud-init, and that tests then use to SSH into them. It comes from
// VMSVC_VM_PASSWORD when that is set, and is otherwise generated once per test process. Every
// caller in the process gets the same value, so a VM created by one helper can be reached by
// another.
var VMServiceVMPassword = sync.OnceValue(func() string {
	if p := os.Getenv(EnvVMServiceVMPassword); p != "" {
		return p
	}
	// rand.Text returns 26 base32 characters (about 128 bits of entropy). The prefix adds a
	// lowercase letter for guest images whose password policy asks for mixed case.
	return "Vm" + rand.Text()
})

// CloudInitSingleQuoted returns s escaped for a single-quoted YAML scalar, as used in cloud-init
// user-data.
func CloudInitSingleQuoted(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}
