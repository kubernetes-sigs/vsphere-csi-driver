module sigs.k8s.io/vsphere-csi-driver/v3/tests/e2e

go 1.27.5

require (
	github.com/davecgh/go-spew v1.1.2-0.20180830191138-d8f796af33cc
	github.com/go-logr/zapr v1.3.0
	github.com/google/uuid v1.6.0
	github.com/hashicorp/go-version v1.9.0
	github.com/kubernetes-csi/external-snapshotter/client/v8 v8.7.0
	github.com/onsi/ginkgo/v2 v2.38.0
	github.com/onsi/gomega v1.45.1
	github.com/pkg/sftp v1.13.10
	github.com/vmware-tanzu/vm-operator/api v1.9.1-0.20261215222613-c0e9c07e77f6
	github.com/vmware-tanzu/vm-operator/external/byok v0.0.0-20261215222613-c0e9c07e77f6
	github.com/vmware/govmomi v0.57.0-alpha.0.0.20261217184448-7148084157ae
	golang.org/x/crypto v0.61.0
	gopkg.in/gcfg.v1 v1.2.3
	gopkg.in/yaml.v2 v2.4.0
	k8s.io/api v0.38.0
	k8s.io/apimachinery v0.38.0
	k8s.io/client-go v0.38.0
	k8s.io/kubectl v0.38.0
	k8s.io/kubernetes v1.38.0
	k8s.io/pod-security-admission v0.38.0
	k8s.io/utils v0.0.0-20260707023825-cf1189d6abe3
	sigs.k8s.io/controller-runtime v0.25.1-0.20261216021116-4d4ceef57fc9
	sigs.k8s.io/vsphere-csi-driver/v3 v3.7.1
)

require (
	cel.dev/cel-go v0.33.4 // indirect
	cel.dev/expr v0.25.3 // indirect
	cyphar.com/go-pathrs v0.2.5 // indirect
	github.com/Azure/go-ansiterm v0.0.0-20250102033503-faa5f7b0171c // indirect
	github.com/MakeNowJust/heredoc v1.0.0 // indirect
	github.com/Masterminds/semver/v3 v3.5.0 // indirect
	github.com/Microsoft/go-winio v0.6.2 // indirect
	github.com/antlr4-go/antlr/v4 v4.13.1 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/blang/semver/v4 v4.0.0 // indirect
	github.com/cenkalti/backoff/v7 v7.0.3 // indirect
	github.com/cert-manager/cert-manager v1.21.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/chai2010/gettext-go v1.0.3 // indirect
	github.com/container-storage-interface/spec v1.14.0 // indirect
	github.com/cyphar/filepath-securejoin v0.7.0 // indirect
	github.com/distribution/reference v0.6.0 // indirect
	github.com/emicklei/go-restful/v3 v3.14.0 // indirect
	github.com/evanphx/json-patch/v5 v5.9.11 // indirect
	github.com/exponent-io/jsonpath v0.0.0-20210407135951-1de76d718b3f // indirect
	github.com/fatih/camelcase v1.0.0 // indirect
	github.com/felixge/httpsnoop v1.1.0 // indirect
	github.com/fsnotify/fsnotify v1.10.1 // indirect
	github.com/fxamacker/cbor/v2 v2.10.0 // indirect
	github.com/go-errors/errors v1.5.1 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/go-openapi/jsonpointer v1.0.2 // indirect
	github.com/go-openapi/jsonreference v1.0.3 // indirect
	github.com/go-openapi/swag/conv v0.29.2 // indirect
	github.com/go-openapi/swag/jsonutils v0.29.2 // indirect
	github.com/go-openapi/swag/pools v0.29.2 // indirect
	github.com/go-openapi/swag/typeutils v0.29.2 // indirect
	github.com/go-task/slim-sprig/v3 v3.0.0 // indirect
	github.com/google/btree v1.1.3 // indirect
	github.com/google/gnostic-models v0.7.1 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/pprof v0.0.0-20261211224611-a146631e369a // indirect
	github.com/gorilla/websocket v1.5.4-0.20250319132907-e064f32e3674 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
	github.com/kr/fs v0.1.0 // indirect
	github.com/kubernetes-csi/external-snapshot-metadata/client v1.2.0 // indirect
	github.com/kylelemons/godebug v1.1.0 // indirect
	github.com/liggitt/tabwriter v0.0.0-20181228230101-89fcab3d43de // indirect
	github.com/mitchellh/go-wordwrap v1.0.1 // indirect
	github.com/moby/spdystream v0.5.1 // indirect
	github.com/moby/sys/mountinfo v0.7.2 // indirect
	github.com/moby/term v0.5.2 // indirect
	github.com/monochromegane/go-gitignore v0.0.0-20200626010858-205db1a8cc00 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/opencontainers/go-digest v1.0.0 // indirect
	github.com/opencontainers/selinux v1.15.1 // indirect
	github.com/pandatix/go-abnf v0.5.5 // indirect
	github.com/peterbourgon/diskv/v3 v3.0.1 // indirect
	github.com/pmezard/go-difflib v1.0.1-0.20181226105442-5d4384ee4fb2 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.74.0 // indirect
	github.com/prometheus/procfs v0.23.0 // indirect
	github.com/robfig/cron/v3 v3.0.1 // indirect
	github.com/russross/blackfriday/v2 v2.1.0 // indirect
	github.com/spf13/cobra v1.10.2 // indirect
	github.com/spf13/pflag v1.1.0 // indirect
	github.com/x448/float16 v0.8.4 // indirect
	github.com/xlab/treeprint v1.2.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc v0.73.0 // indirect
	go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp v0.73.0 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.opentelemetry.io/proto/otlp v1.11.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
	go.yaml.in/yaml/v2 v2.4.5 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/exp v0.0.0-20261113113407-e3970619a1a4 // indirect
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/oauth2 v0.38.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/term v0.49.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	golang.org/x/tools v0.54.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/grpc v1.86.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/check.v1 v1.0.0-20201130134442-10cb98267c6c // indirect
	gopkg.in/evanphx/json-patch.v4 v4.13.0 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
	gopkg.in/warnings.v0 v0.1.2 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	k8s.io/apiextensions-api v0.38.0 // indirect
	k8s.io/apiextensions-apiserver v0.38.0 // indirect
	k8s.io/apiserver v0.38.0 // indirect
	k8s.io/cli-runtime v0.38.0 // indirect
	k8s.io/cloud-provider v0.36.1 // indirect
	k8s.io/component-base v0.38.0 // indirect
	k8s.io/component-helpers v0.38.0 // indirect
	k8s.io/controller-manager v0.38.0 // indirect
	k8s.io/cri-api v0.38.0 // indirect
	k8s.io/cri-client v0.36.1 // indirect
	k8s.io/dynamic-resource-allocation v0.38.0 // indirect
	k8s.io/klog/v2 v2.140.0 // indirect
	k8s.io/ktesting v0.38.0 // indirect
	k8s.io/kube-openapi v0.0.0-20261014044854-ca3452a79603 // indirect
	k8s.io/kube-scheduler v0.36.1 // indirect
	k8s.io/kubelet v0.38.0 // indirect
	k8s.io/mount-utils v0.38.0 // indirect
	k8s.io/sample-controller v0.38.0 // indirect
	k8s.io/streaming v0.38.0 // indirect
	sigs.k8s.io/apiserver-network-proxy/konnectivity-client v0.37.1 // indirect
	sigs.k8s.io/cluster-api v1.13.3 // indirect
	sigs.k8s.io/gateway-api v1.6.0 // indirect
	sigs.k8s.io/json v0.0.0-20250730193827-2d320260d730 // indirect
	sigs.k8s.io/kustomize/api v0.21.3 // indirect
	sigs.k8s.io/kustomize/kyaml v0.21.3 // indirect
	sigs.k8s.io/randfill v1.0.0 // indirect
	sigs.k8s.io/structured-merge-diff/v7 v7.0.1 // indirect
	sigs.k8s.io/yaml v1.6.0 // indirect
)

replace (
	k8s.io/api => k8s.io/api v0.38.0
	k8s.io/apiextensions-apiserver => k8s.io/apiextensions-apiserver v0.38.0
	k8s.io/apimachinery => k8s.io/apimachinery v0.38.0
	k8s.io/apiserver => k8s.io/apiserver v0.38.0
	k8s.io/cli-runtime => k8s.io/cli-runtime v0.38.0
	k8s.io/client-go => k8s.io/client-go v0.38.0
	k8s.io/cloud-provider => k8s.io/cloud-provider v0.38.0
	k8s.io/cluster-bootstrap => k8s.io/cluster-bootstrap v0.38.0
	k8s.io/code-generator => k8s.io/code-generator v0.38.0
	k8s.io/component-base => k8s.io/component-base v0.38.0
	k8s.io/component-helpers => k8s.io/component-helpers v0.38.0
	k8s.io/controller-manager => k8s.io/controller-manager v0.38.0
	k8s.io/cri-api => k8s.io/cri-api v0.38.0
	k8s.io/cri-client => k8s.io/cri-client v0.38.0
	k8s.io/cri-streaming => k8s.io/cri-streaming v0.38.0
	k8s.io/csi-translation-lib => k8s.io/csi-translation-lib v0.38.0
	k8s.io/dynamic-resource-allocation => k8s.io/dynamic-resource-allocation v0.38.0
	k8s.io/endpointslice => k8s.io/endpointslice v0.38.0
	k8s.io/externaljwt => k8s.io/externaljwt v0.38.0
	k8s.io/kms => k8s.io/kms v0.38.0
	k8s.io/kube-aggregator => k8s.io/kube-aggregator v0.38.0
	k8s.io/kube-controller-manager => k8s.io/kube-controller-manager v0.38.0
	k8s.io/kube-proxy => k8s.io/kube-proxy v0.38.0
	k8s.io/kube-scheduler => k8s.io/kube-scheduler v0.38.0
	k8s.io/kubectl => k8s.io/kubectl v0.38.0
	k8s.io/kubelet => k8s.io/kubelet v0.38.0
	k8s.io/kubernetes => k8s.io/kubernetes v1.38.0
	k8s.io/metrics => k8s.io/metrics v0.38.0
	k8s.io/mount-utils => k8s.io/mount-utils v0.38.0
	k8s.io/pod-security-admission => k8s.io/pod-security-admission v0.38.0
	k8s.io/sample-apiserver => k8s.io/sample-apiserver v0.38.0
	k8s.io/sample-cli-plugin => k8s.io/sample-cli-plugin v0.38.0
	k8s.io/sample-controller => k8s.io/sample-controller v0.38.0
	sigs.k8s.io/vsphere-csi-driver/v3 => ../../
)
