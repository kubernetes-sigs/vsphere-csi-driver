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

// Package logsafe masks credentials before code writes them to logs.
//
// The e2e suite runs shell commands on remote hosts, and many of those commands carry a vCenter
// password inline (for example export GOVC_URL='https://user:password@host:443'). Test output is
// captured by CI and retained, so any command, or any error that quotes a command, must go through
// Cmd before it is logged.
package logsafe

import (
	"fmt"
	"regexp"
	"strings"
)

// Mask is the fixed placeholder written in place of a secret. It does not depend on the length of
// the secret it replaces.
const Mask = "****"

type rule struct {
	re   *regexp.Regexp
	repl string
}

var rules = []rule{
	// user:password@host in a single-quoted URL, as in export GOVC_URL='https://user:password@host'.
	// A shell would end the quoted string at the next single quote, so everything up to the last '@'
	// before it belongs to the userinfo, whatever characters it holds: the user
	// (administrator@vsphere.local) and the password may contain '@', ':', '"' or whitespace.
	{regexp.MustCompile(`('(?:https?|ftp|ssh)://[^:'/]*:)[^']*@([^@']*')`), "${1}" + Mask + "@${2}"},
	// The same in an unquoted token. The password cannot be told apart from the rest of the command
	// there, so it is taken to end at the first quote or whitespace.
	{regexp.MustCompile(`((?:https?|ftp|ssh)://[^:'"\s/]*:)[^'"\s]*@([^@'"\s]*)`), "${1}" + Mask + "@${2}"},
	// Environment-style assignments: GOVC_PASSWORD=..., VSPHERE_PASSWORD='...', TOKEN="..."
	{regexp.MustCompile(`(?i)(\b[A-Z0-9_]*(?:PASSWORD|PASSWD|SECRET|TOKEN|API_?KEY)[A-Z0-9_]*=)('[^']*'|"[^"]*"|\S+)`),
		"${1}" + Mask},
	// INI-style config lines such as password = "..." or cloudadminpassword = "..." (including
	// vmc-devopspassword), as written into the generated vSphere config secret. The value is taken
	// to be the rest of the line, because the e2e helpers write it between quotes without escaping,
	// so a password may itself contain a double quote.
	{regexp.MustCompile(`(?im)(\b[a-z0-9_-]*(?:password|passwd)\s*=\s*).*$`), "${1}" + Mask},
	// dcli-style option: +password X
	{regexp.MustCompile(`(?i)(\+password\s+)('[^']*'|"[^"]*"|\S+)`), "${1}" + Mask},
	// govc single-dash password flag on the SSO user commands: govc sso.user.create -p X user
	{regexp.MustCompile(`(?i)(\bgovc\s+sso\.user\.\w+\b[^;\n|&]*?\s-p(?:=|\s+))('[^']*'|"[^"]*"|\S+)`),
		"${1}" + Mask},
	// curl basic-auth: -u user:password and --user user:password, in single quotes, double quotes or
	// bare. The user is kept so the log still shows which account was used. HTTP basic auth cannot have
	// a ':' in the user name but can in the password, so everything after the FIRST ':' is masked.
	// A bare -u user (no password, curl would prompt) has no ':' and is left alone.
	{regexp.MustCompile(`(?i)(\bcurl\b[^;\n|]*?\s(?:-u|--user)(?:=|\s+)')([^:']*):[^']*'`), "${1}${2}:" + Mask + "'"},
	{regexp.MustCompile(`(?i)(\bcurl\b[^;\n|]*?\s(?:-u|--user)(?:=|\s+)")([^:"]*):[^"]*"`), "${1}${2}:" + Mask + "\""},
	{regexp.MustCompile(`(?i)(\bcurl\b[^;\n|]*?\s(?:-u|--user)(?:=|\s+))([^:\s'"]+):\S+`), "${1}${2}:" + Mask},
	// HTTP headers that carry a secret, as passed to curl: -H 'vmware-api-session-id: X',
	// -H "Authorization: Bearer X", --header 'Cookie: X'. The header name is kept, the value masked.
	{regexp.MustCompile(`(?i)((?:-H|--header)(?:=|\s+)['"]?(?:vmware-api-session-id|authorization|proxy-authorization|` +
		`csp-auth-token|x-api-key|x-auth-token|cookie|set-cookie)\s*:\s*)[^'"\n]*`), "${1}" + Mask},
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

// ParseError returns err with any configuration value removed from its message, for use on errors
// from gcfg when it reads a config file that also holds passwords.
//
// gcfg reports a value that does not fit its field's type (a bool, an int, a duration, ...) by
// quoting the value, for example: failed to parse bool `abc` at section "Global", variable
// "insecure-flag". Only the " at section ..." location is kept. Every other error is returned
// unchanged and so keeps its real cause: syntax errors carry a "line:column:" position and fixed
// text, "can't store data at section ..." names an unknown key, and I/O errors from reading the
// file carry the path. None of those quote a value.
func ParseError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if !strings.Contains(msg, "failed to parse") {
		return err
	}
	if i := strings.LastIndex(msg, " at section "); i >= 0 {
		return fmt.Errorf("invalid value in config file%s", msg[i:])
	}
	return fmt.Errorf("failed to parse config file")
}

// maskedError is an error whose message has been masked but that still unwraps to the original, so
// errors.Is and errors.As keep working for callers that inspect the cause.
type maskedError struct {
	msg string
	err error
}

func (e *maskedError) Error() string { return e.msg }
func (e *maskedError) Unwrap() error { return e.err }

// Error returns err with credentials masked in its message. An error that holds none is returned
// as is.
func Error(err error) error {
	if err == nil {
		return nil
	}
	if masked := Cmd(err.Error()); masked != err.Error() {
		return &maskedError{msg: masked, err: err}
	}
	return err
}
