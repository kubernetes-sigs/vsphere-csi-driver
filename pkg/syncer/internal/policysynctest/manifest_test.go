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

package policysynctest

import (
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/rest/fake"
)

func TestServerManifestWithSuffixedMinor(t *testing.T) {
	client := fake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "/version", req.URL.Path)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"major":"1","minor":"34+"}`)),
		}, nil
	})
	cfg := &rest.Config{Host: "https://example.test", Transport: client.Transport}
	require.Equal(t, filepath.Join("manifests", "supervisorcluster", "1.34", "cns-csi.yaml"), ServerManifest(t, cfg, ""))
}
