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

// Package logsafe masks credentials before the e2e suite writes them to logs.
//
// The e2e suite runs shell commands on remote hosts, and many of those commands carry a vCenter
// password inline (for example export GOVC_URL='https://user:password@host:443'). Test output is
// captured by CI and retained, so any command, or any error that quotes a command, must go through
// Cmd or Error before it is logged, and commands must be run through SSH.
//
// The masking itself lives in pkg/common/utils/logsafe so that its unit tests run with make unit.
// This package adds SSH, which needs the e2e framework.
package logsafe

import (
	"context"

	fssh "k8s.io/kubernetes/test/e2e/framework/ssh"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils/logsafe"
)

// Mask is the fixed placeholder written in place of a secret.
const Mask = logsafe.Mask

// Cmd returns cmd with credentials replaced by Mask.
func Cmd(cmd string) string { return logsafe.Cmd(cmd) }

// Error returns err with credentials masked in its message, keeping the original as its cause.
func Error(err error) error { return logsafe.Error(err) }

// ParseError returns a gcfg error with any quoted configuration value removed.
func ParseError(err error) error { return logsafe.ParseError(err) }

// SSH runs cmd on host through the e2e framework, like fssh.SSH, and returns a result and an error
// that are safe to log. fssh.SSH records the raw command in Result.Cmd, which fssh.LogResult and a
// %v of the result print, and quotes it in the errors it returns ("failed running `<cmd>` on ..."),
// so a command that carries a password would otherwise reach the test output through either.
func SSH(ctx context.Context, cmd, host, provider string) (fssh.Result, error) {
	result, err := fssh.SSH(ctx, cmd, host, provider)
	result.Cmd = Cmd(result.Cmd)
	return result, Error(err)
}
