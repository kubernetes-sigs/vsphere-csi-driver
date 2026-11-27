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
	"strings"
	"testing"
)

func TestCmdMasksSecrets(t *testing.T) {
	cases := []struct {
		name, in, secret string
	}{
		{"govc url", "export GOVC_INSECURE=1;export GOVC_URL='https://administrator@vsphere.local:Pa55w0rd!@10.0.0.1:443';govc ls /dc", "Pa55w0rd!"},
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

func TestCmdKeepsUserAndHost(t *testing.T) {
	got := Cmd("export GOVC_URL='https://administrator@vsphere.local:Pa55@10.0.0.1:443'")
	if !strings.Contains(got, "administrator@vsphere.local") || !strings.Contains(got, "10.0.0.1:443") {
		t.Errorf("user and host should remain for debugging, got %q", got)
	}
}
