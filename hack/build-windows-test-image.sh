#!/usr/bin/env bash
#
# Builds the Windows vSphere CSI driver image (the one used by the vsphere-csi-node-windows
# DaemonSet) from the CURRENT WORKING TREE and pushes it to a registry, for testing a change.
#
# It follows the same steps as build_driver_images_windows() in hack/release.sh, with two
# differences that matter for a test build:
#   - OSVERSION defaults to ltsc2022 (release.sh hard-codes 1809)
#   - the image is pushed to the registry (release.sh writes a filesystem tar by default)
#
# Requirements: docker with the buildx plugin, and a login to PUSH_REGISTRY
# (docker login, or run this inside docker.withRegistry in Jenkins).
#
# Usage:
#   hack/build-windows-test-image.sh
#   OSVERSION=ltsc2022 IMAGE_TAG=readonly-fix-1 hack/build-windows-test-image.sh
#   PUSH=false hack/build-windows-test-image.sh        # build only, do not push

set -o errexit
set -o nounset
set -o pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Registry the image is pushed to, and the host name the cluster nodes pull it from.
PUSH_REGISTRY="${PUSH_REGISTRY:-csi-driver-and-syncer-docker-local.artifactory.vcfd.broadcom.net}"
PULL_REGISTRY="${PULL_REGISTRY:-csi-driver-and-syncer-docker-local.packages.vcfd.broadcom.net}"
IMAGE_NAME="${IMAGE_NAME:-vsphere-csi-windows-driver}"

# Must match the Windows Server version of the worker nodes (ltsc2022 = Windows Server 2022).
OSVERSION="${OSVERSION:-ltsc2022}"
ARCH="${ARCH:-amd64}"

# "-dirty" is added when the working tree has uncommitted changes, so the tag shows it.
GIT_DESCRIBE="$(git describe --always --dirty)"
IMAGE_TAG="${IMAGE_TAG:-${GIT_DESCRIBE}}"
VERSION="$(git describe --tags --always --dirty)"

# Same defaults as hack/release.sh. CUSTOM_REPO_FOR_GOLANG must end with '/'.
GOLANG_IMAGE="${GOLANG_IMAGE:-${CUSTOM_REPO_FOR_GOLANG:-}golang:1.27.1}"
GOPROXY="${GOPROXY:-https://proxy.golang.org}"
BUILDKIT_IMAGE="${BUILDKIT_IMAGE:-moby/buildkit:v0.10.6}"

# Optional mirrors, for build hosts that cannot reach mcr.microsoft.com or gcr.io.
# Give the repository path only, without a tag, for example:
#   NANOSERVER_REPO=my-mirror.example.com/windows/nanoserver
#   CORE_CACHE_REPO=my-mirror.example.com/e2e-test-images/windows-servercore-cache
NANOSERVER_REPO="${NANOSERVER_REPO:-}"
CORE_CACHE_REPO="${CORE_CACHE_REPO:-}"

PUSH="${PUSH:-true}"
# Set to true only if you really want an image without the read-only fix.
SKIP_FIX_CHECK="${SKIP_FIX_CHECK:-false}"

BUILDER_NAME="vsphere-csi-win-test-builder"
FULL_IMAGE="${PUSH_REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}"
PULL_IMAGE="${PULL_REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}"

function fatal() {
  echo "ERROR: $*" >&2
  exit 1
}

command -v docker >/dev/null || fatal "docker is not installed"
docker buildx version >/dev/null 2>&1 || fatal "docker buildx is not available"

# Guard against building the wrong code: the node log that showed the old image was the reason
# for this check. The marker string only exists in the read-only fix.
MOUNTER=pkg/csi/service/mounter/mounter_windows.go
if [[ "${SKIP_FIX_CHECK}" != "true" ]] && \
   ! grep -q 'is read-only, clearing the read-only attribute' "${MOUNTER}"; then
  fatal "${MOUNTER} does not contain the read-only fix (branch: $(git rev-parse --abbrev-ref HEAD))." \
        "Check out the branch with the fix, or set SKIP_FIX_CHECK=true."
fi

echo "Branch:        $(git rev-parse --abbrev-ref HEAD)"
echo "Commit:        $(git rev-parse --short HEAD)"
echo "Dirty tree:    $([[ -n "$(git status --porcelain --untracked-files=no)" ]] && echo yes || echo no)"
echo "OS version:    ${OSVERSION}"
echo "Image to push: ${FULL_IMAGE}"
echo "Nodes pull:    ${PULL_IMAGE}"

# Use a temporary copy of the Dockerfile, so that optional mirrors never change the repo.
DOCKERFILE="$(mktemp -t Dockerfile.windows.XXXXXX)"
cleanup() {
  rm -f "${DOCKERFILE}"
  # The builder is kept on purpose: it holds the build cache (the Go build takes a long time).
  # Remove it manually with: docker buildx rm "${BUILDER_NAME}"
}
trap cleanup EXIT

cp images/windows/driver/Dockerfile "${DOCKERFILE}"
if [[ -n "${NANOSERVER_REPO}" ]]; then
  sed -i.bak "s|mcr.microsoft.com/windows/nanoserver|${NANOSERVER_REPO}|" "${DOCKERFILE}"
  grep -q "${NANOSERVER_REPO}" "${DOCKERFILE}" || fatal "could not apply NANOSERVER_REPO to the Dockerfile"
fi
if [[ -n "${CORE_CACHE_REPO}" ]]; then
  sed -i.bak "s|gcr.io/k8s-staging-e2e-test-images/windows-servercore-cache|${CORE_CACHE_REPO}|" "${DOCKERFILE}"
  grep -q "${CORE_CACHE_REPO}" "${DOCKERFILE}" || fatal "could not apply CORE_CACHE_REPO to the Dockerfile"
fi
rm -f "${DOCKERFILE}.bak"

# Builder for windows/amd64 images. The Go build stage itself runs on linux/amd64.
if ! docker buildx inspect "${BUILDER_NAME}" >/dev/null 2>&1; then
  docker buildx create \
    --name "${BUILDER_NAME}" \
    --driver docker-container \
    --driver-opt "image=${BUILDKIT_IMAGE}" \
    --platform windows/amd64
fi

OUTPUT_FLAG=(--push)
if [[ "${PUSH}" != "true" ]]; then
  # Filesystem tar only: a Windows image cannot be loaded into a Linux docker daemon.
  mkdir -p .build
  OUTPUT_FLAG=(--output "type=tar,dest=.build/windows-driver-test.tar")
fi

docker buildx build \
  --builder "${BUILDER_NAME}" \
  --platform windows/amd64 \
  --file "${DOCKERFILE}" \
  --tag "${FULL_IMAGE}" \
  --build-arg "OSVERSION=${OSVERSION}" \
  --build-arg "ARCH=${ARCH}" \
  --build-arg "VERSION=${VERSION}" \
  --build-arg "GIT_COMMIT=$(git rev-parse HEAD)" \
  --build-arg "GIT_BRANCH=$(git rev-parse --abbrev-ref HEAD)" \
  --build-arg "GOPROXY=${GOPROXY}" \
  --build-arg "GOLANG_IMAGE=${GOLANG_IMAGE}" \
  "${OUTPUT_FLAG[@]}" \
  .

if [[ "${PUSH}" != "true" ]]; then
  echo "Built without pushing. Filesystem tar: .build/windows-driver-test.tar"
  exit 0
fi

echo
echo "Pushed: ${FULL_IMAGE}"
docker buildx imagetools inspect "${FULL_IMAGE}" | head -12 || true

cat <<EOF

Next, on the guest cluster (nodes pull through ${PULL_REGISTRY}):

  kubectl -n vmware-system-csi set image ds/vsphere-csi-node-windows \\
    vsphere-csi-node=${PULL_IMAGE}

Then check:
  kubectl -n vmware-system-csi get ds vsphere-csi-node-windows \\
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="vsphere-csi-node")].image}{"\n"}'
  kubectl -n vmware-system-csi get pods -o wide | grep windows
EOF
