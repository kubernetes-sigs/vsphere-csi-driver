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

package types

import "testing"

func TestFQDNEqual(t *testing.T) {
	host := NewFQDN("VC.Example.com.")
	tests := []struct {
		name  string
		other string
		want  bool
	}{
		{"identical", "vc.example.com", true},
		{"different case", "VC.EXAMPLE.COM", true},
		{"trailing dot", "vc.example.com.", true},
		{"trailing dot and case", "Vc.Example.Com.", true},
		{"different host", "vc2.example.com", false},
		{"empty", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := host.Equal(tc.other); got != tc.want {
				t.Errorf("Equal(%q) = %v, want %v", tc.other, got, tc.want)
			}
		})
	}
}
