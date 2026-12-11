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

package logsafe

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
)

func TestCmdMasksSecrets(t *testing.T) {
	cases := []struct {
		name, in, secret string
	}{
		{"govc url",
			"export GOVC_INSECURE=1;export GOVC_URL='https://administrator@vsphere.local:Pa55w0rd!@10.0.0.1:443';" +
				"govc ls /dc",
			"Pa55w0rd!"},
		// The password this change removed from a doc comment: it holds ", \\, ? and ( characters.
		{"url password with double quote", `export GOVC_URL='https://u:qd?\/"K=O_<ZQw~s4g(S@vc:443';govc ls`,
			`qd?\/"K=O_<ZQw~s4g(S`},
		{"url password with space", "export GOVC_URL='https://u:Pa55 w0rd@vc:443';govc ls", "Pa55 w0rd"},
		{"ini password with double quote", "password = \"qd?\\/\"K=O_<ZQw~s4g(S\"\nport = \"443\"",
			`K=O_<ZQw~s4g(S`},
		{"govc sso.user.create -p",
			"export GOVC_URL='https://admin:pw@vc:443';govc sso.user.create -p S3cretTestPwd testuser",
			"S3cretTestPwd"},
		{"govc sso.user.update -p", "govc sso.user.update -p S3cretTestPwd testuser", "S3cretTestPwd"},
		// createVcSession4RestApis builds exactly this command with the vCenter UI password.
		{"curl -u single quotes",
			"curl -k -X POST https://10.0.0.1/rest/com/vmware/cis/session -u 'Administrator@vsphere.local:Pa55w0rd!'",
			"Pa55w0rd!"},
		{"curl -u password with colon, at and space",
			"curl -k https://vc/rest/x -u 'admin@vsphere.local:p:w@ss word'", "p:w@ss word"},
		{"curl -u password with colon keeps no prefix", "curl -k https://vc/rest/x -u 'admin:ab:cd'", "ab:cd"},
		{"curl -u double quotes", `curl -k https://vc/rest/x -u "admin@vsphere.local:Pa55w0rd!"`, "Pa55w0rd!"},
		{"curl -u bare", "curl -k https://vc/rest/x -u admin@vsphere.local:Pa55w0rd!", "Pa55w0rd!"},
		{"curl --user", "curl --user admin:Pa55w0rd! https://vc/rest/x", "Pa55w0rd!"},
		{"curl --user=", "curl --user='admin:Pa55w0rd!' https://vc/rest/x", "Pa55w0rd!"},
		{"curl session id header",
			"curl -k -X PATCH 'https://vc/api/x' -H 'vmware-api-session-id: 9f3a7c21d4e05b' " +
				"-H 'Content-type: application/json'",
			"9f3a7c21d4e05b"},
		{"curl bearer header", `curl -H "Authorization: Bearer eyJhbGciOi.payload.sig" https://vc/api`,
			"eyJhbGciOi.payload.sig"},
		{"curl cookie header", "curl --header 'Cookie: JSESSIONID=abc123' https://vc/api", "abc123"},
		{"curl -u with query string in the url", "curl -k 'https://vc/rest/x?a=1&b=2' -u 'admin:Pa55w0rd!'",
			"Pa55w0rd!"},
		{"password with at and colon", "export GOVC_URL='https://u:p@ss:w0rd@vc:443';govc ls", "p@ss:w0rd"},
		{"env password", "GOVC_PASSWORD='S3cret Value' govc about", "S3cret Value"},
		{"env token", "export SESSION_TOKEN=abc123def; run", "abc123def"},
		{"sshpass", "sshpass -p hunter2 ssh root@host", "hunter2"},
		{"flag", "tool --password=hunter2 --other x", "hunter2"},
		{"ini password", "[VirtualCenter \"vc\"]\nuser = \"u\"\npassword = \"Pa55 w0rd\"\nport = \"443\"", "Pa55 w0rd"},
		{"ini vmc password", "cloudadminpassword = \"cl0udSecret\"\nvmc-devopspassword = \"d3vopsSecret\"", "d3vopsSecret"},
		{"dcli", "dcli +username administrator +password S3cretPwd +skip +show com", "S3cretPwd"},
	}
	for _, c := range cases {
		got := Cmd(c.in)
		if strings.Contains(got, c.secret) {
			t.Errorf("%s: secret survived: %q", c.name, got)
		}
		if !strings.Contains(got, Mask) {
			t.Errorf("%s: expected the mask in %q", c.name, got)
		}
	}
}

func TestCmdKeepsHarmlessText(t *testing.T) {
	for _, in := range []string{
		"govc ls /Datacenter/vm",
		"export GOVC_INSECURE=1;",
		"curl https://example.com/path?a=b",
		"ssh root@10.0.0.1 'ls -l'",
		"sshpass -f token.txt ssh root@host",
		"[Global]\ncluster-id = \"c1\"\nport = \"443\"",
	} {
		if got := Cmd(in); got != in {
			t.Errorf("harmless text changed: %q -> %q", in, got)
		}
	}
}

func TestCmdKeepsRestOfCommandAfterGovcPasswordFlag(t *testing.T) {
	got := Cmd("govc sso.user.create -p S3cretTestPwd testuser")
	if !strings.HasSuffix(got, " testuser") {
		t.Errorf("the user name after the masked password should remain, got %q", got)
	}
}

func TestParseError(t *testing.T) {
	if ParseError(nil) != nil {
		t.Error("nil must stay nil")
	}
	// gcfg typed-value errors quote the rejected value: only the location may survive.
	quoted := fmt.Errorf("failed to parse bool `Pa55w0rd!` at section \"Global\", variable \"insecure-flag\"")
	got := ParseError(quoted).Error()
	if strings.Contains(got, "Pa55w0rd") || !strings.Contains(got, "insecure-flag") {
		t.Errorf("value must go and the variable must stay, got %q", got)
	}
	noLocation := fmt.Errorf("failed to parse int `Pa55w0rd!`")
	if got := ParseError(noLocation).Error(); strings.Contains(got, "Pa55w0rd") {
		t.Errorf("value survived: %q", got)
	}
	// Errors that are not about a value keep their real cause.
	syntax := fmt.Errorf("3:19: unknown escape sequence")
	if got := ParseError(syntax); got != syntax {
		t.Errorf("positioned syntax errors should pass through, got %v", got)
	}
	pathErr := &fs.PathError{Op: "read", Path: "/etc/cloud/csi-vsphere.conf", Err: errors.New("is a directory")}
	if got := ParseError(pathErr); got != error(pathErr) {
		t.Errorf("I/O errors should pass through unchanged, got %v", got)
	}
	unknownKey := fmt.Errorf("can't store data at section \"Global\", variable \"passwrd\"")
	if got := ParseError(unknownKey); got != unknownKey {
		t.Errorf("unknown-key warnings should pass through unchanged, got %v", got)
	}
	other := fmt.Errorf("unexpected EOF")
	if got := ParseError(other); got != other {
		t.Errorf("unrelated errors should pass through unchanged, got %v", got)
	}
}

func TestErrorMasksMessageAndKeepsCause(t *testing.T) {
	if Error(nil) != nil {
		t.Error("nil must stay nil")
	}
	cause := errors.New("failed running `export GOVC_URL='https://u:Pa55w0rd@vc:443';govc ls` on root@host: 'exit 1'")
	got := Error(fmt.Errorf("wrapped: %w", cause))
	if strings.Contains(got.Error(), "Pa55w0rd") {
		t.Errorf("password survived in %q", got)
	}
	if !errors.Is(got, cause) {
		t.Error("the masked error must still unwrap to the original cause")
	}
	clean := errors.New("connection refused")
	if Error(clean) != clean {
		t.Error("an error with no credential must be returned as is")
	}
}

func TestCmdKeepsCurlUserAndRestOfCommand(t *testing.T) {
	got := Cmd("curl -k -X POST https://10.0.0.1/rest/com/vmware/cis/session " +
		"-u 'Administrator@vsphere.local:Pa55w0rd!'")
	want := "curl -k -X POST https://10.0.0.1/rest/com/vmware/cis/session " +
		"-u 'Administrator@vsphere.local:" + Mask + "'"
	if got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	// curl without a password in -u has nothing to mask.
	if in := "curl -k https://vc/rest/x -u admin"; Cmd(in) != in {
		t.Errorf("-u without a password should be unchanged, got %q", Cmd(in))
	}
}

func TestCmdKeepsHeaderNamesAndOtherHeaders(t *testing.T) {
	got := Cmd("curl -H 'vmware-api-session-id: 9f3a7c21d4e05b' -H 'Content-type: application/json' https://vc/api")
	want := "curl -H 'vmware-api-session-id: " + Mask + "' -H 'Content-type: application/json' https://vc/api"
	if got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}

func TestCmdKeepsUserAndHost(t *testing.T) {
	got := Cmd("export GOVC_URL='https://administrator@vsphere.local:Pa55@10.0.0.1:443'")
	if !strings.Contains(got, "administrator@vsphere.local") || !strings.Contains(got, "10.0.0.1:443") {
		t.Errorf("user and host should remain for debugging, got %q", got)
	}
}
