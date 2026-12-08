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

package config

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
)

func TestVirtualCenterConfigStringRedactsSecrets(t *testing.T) {
	vc := VirtualCenterConfig{
		User:                  "administrator@vsphere.local",
		Password:              "s3cr3t-Passw0rd!",
		VCSessionManagerToken: "tok-abc123",
	}
	out := vc.String()
	for _, secret := range []string{vc.User, vc.Password, vc.VCSessionManagerToken} {
		if strings.Contains(out, secret) {
			t.Errorf("String() leaked %q: %s", secret, out)
		}
	}
	if !strings.Contains(out, "Password:****") {
		t.Errorf("expected fixed-length mask for Password, got: %s", out)
	}
}

func TestConfigStringRedactsGlobalCredentials(t *testing.T) {
	var cfg Config
	cfg.Global.User = "administrator@vsphere.local"
	cfg.Global.Password = "s3cr3t-Passw0rd!"
	cfg.Global.VCenterPort = "443"
	for _, out := range []string{cfg.String(), fmt.Sprintf("%v", cfg), fmt.Sprintf("%+v", &cfg)} {
		if strings.Contains(out, cfg.Global.Password) || strings.Contains(out, cfg.Global.User) {
			t.Errorf("Config formatting leaked credentials: %s", out)
		}
		if !strings.Contains(out, "443") {
			t.Errorf("expected non-sensitive fields to remain visible: %s", out)
		}
	}
	// The caller's Config must not be modified by formatting it.
	if cfg.Global.Password != "s3cr3t-Passw0rd!" {
		t.Errorf("String() mutated the receiver's password")
	}
}

func TestReadConfigDoesNotEchoRejectedValues(t *testing.T) {
	const secret = "Sup3rSecretValue"
	cases := map[string]string{
		"bool":    "[Global]\ninsecure-flag = " + secret + "\n",
		"int":     "[Global]\nquery-limit = " + secret + "\n",
		"gc-bool": "[Global]\ninsecure-flag = " + secret + "\n",
	}
	for name, content := range cases {
		var err error
		if name == "gc-bool" {
			_, err = ReadGCConfig(context.Background(), strings.NewReader(content))
		} else {
			_, err = ReadConfig(context.Background(), strings.NewReader(content))
		}
		if err == nil {
			t.Fatalf("%s: expected a parse error", name)
		}
		if strings.Contains(strings.ToLower(err.Error()), strings.ToLower(secret)) {
			t.Errorf("%s: error echoed the rejected value: %v", name, err)
		}
		if !strings.Contains(err.Error(), "insecure-flag") && !strings.Contains(err.Error(), "query-limit") {
			t.Errorf("%s: error should still name the offending variable: %v", name, err)
		}
	}
}

func TestRedactConfigParseError(t *testing.T) {
	if redactConfigParseError(nil) != nil {
		t.Error("nil must stay nil")
	}
	syntax := fmt.Errorf("3:19: unknown escape sequence")
	if got := redactConfigParseError(syntax); got != syntax {
		t.Errorf("positioned syntax errors should pass through, got %v", got)
	}
	tricky := fmt.Errorf("failed to parse \"x at section y\" as bool: boom at section \"Global\", " +
		"variable \"insecure-flag\"")
	got := redactConfigParseError(tricky).Error()
	if strings.Contains(got, "boom") || strings.Contains(got, "x at section y") {
		t.Errorf("value text survived redaction: %s", got)
	}
	if !strings.Contains(got, "insecure-flag") {
		t.Errorf("the offending variable should remain, got %s", got)
	}
	noLocation := fmt.Errorf("failed to parse int `Pa55w0rd!`")
	if got := redactConfigParseError(noLocation).Error(); strings.Contains(got, "Pa55w0rd") {
		t.Errorf("value survived redaction: %s", got)
	}
}

// Errors that do not quote a value keep their real cause, so a misconfigured secret mount or a
// typo in a key name is still diagnosable from the log.
func TestRedactConfigParseErrorKeepsRealCauseOfOtherErrors(t *testing.T) {
	pathErr := &fs.PathError{Op: "read", Path: "/etc/cloud/csi-vsphere.conf", Err: errors.New("is a directory")}
	unknownKey := fmt.Errorf("can't store data at section \"Global\", variable \"passwrd\"")
	other := fmt.Errorf("unexpected EOF")
	for _, err := range []error{pathErr, unknownKey, other} {
		if got := redactConfigParseError(err); got != err {
			t.Errorf("error without a quoted value should pass through unchanged, got %v for %v", got, err)
		}
	}
}

func TestVirtualCenterConfigStringShowsUnsetCredentialsAsEmpty(t *testing.T) {
	out := VirtualCenterConfig{}.String()
	if !strings.Contains(out, "User: ") || !strings.Contains(out, "Password: ") {
		t.Errorf("unset credentials should be shown empty, not masked, got %s", out)
	}
	if strings.Contains(out, redactedValue) {
		t.Errorf("nothing to mask in an empty config, got %s", out)
	}
}
