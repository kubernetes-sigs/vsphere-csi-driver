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

// Package logsafe masks credentials before test code writes them to logs.
//
// The e2e suite runs shell commands on remote hosts, and many of those commands carry a vCenter
// password inline (for example export GOVC_URL='https://user:password@host:443'). Test output is
// captured by CI and retained, so any command, or any error that quotes a command, must go through
// Cmd before it is logged.
package logsafe

import "regexp"

// Mask is the fixed placeholder written in place of a secret. It does not depend on the length of
// the secret it replaces.
const Mask = "****"

type rule struct {
	re   *regexp.Regexp
	repl string
}

var rules = []rule{
	// user:password@host in a URL. Both the user (administrator@vsphere.local) and the password may
	// contain '@', so the userinfo is taken to end at the last '@' of the token; a host never
	// contains one. Only the password is replaced, so the user and host stay available for debugging.
	{regexp.MustCompile(`((?:https?|ftp|ssh)://[^:'"\s]*:)[^'"\s]*@([^@'"\s]*)`), "${1}" + Mask + "@${2}"},
	// Environment-style assignments: GOVC_PASSWORD=..., VSPHERE_PASSWORD='...', TOKEN="..."
	{regexp.MustCompile(`(?i)(\b[A-Z0-9_]*(?:PASSWORD|PASSWD|SECRET|TOKEN|API_?KEY)[A-Z0-9_]*=)('[^']*'|"[^"]*"|\S+)`),
		"${1}" + Mask},
	// INI-style config lines such as password = "..." or cloudadminpassword = "..." (including
	// vmc-devopspassword), as written into the generated vSphere config secret.
	{regexp.MustCompile(`(?i)(\b[a-z0-9_-]*(?:password|passwd)\s*=\s*)("[^"]*"|'[^']*'|[^\s"']+)`), "${1}" + Mask},
	// dcli-style option: +password X
	{regexp.MustCompile(`(?i)(\+password\s+)('[^']*'|"[^"]*"|\S+)`), "${1}" + Mask},
	// Command-line flags: sshpass -p X, --password X, --password=X
	{regexp.MustCompile(`(?i)(\bsshpass\s+-p\s+)('[^']*'|"[^"]*"|\S+)`), "${1}" + Mask},
	{regexp.MustCompile(`(?i)(--(?:password|passwd|token)(?:=|\s+))('[^']*'|"[^"]*"|\S+)`), "${1}" + Mask},
}

// Cmd returns cmd with credentials replaced by Mask. Text that holds no credential is returned
// unchanged.
func Cmd(cmd string) string {
	for _, r := range rules {
		cmd = r.re.ReplaceAllString(cmd, r.repl)
	}
	return cmd
}
