#!/usr/bin/env bash
# Rebuilds Tenvor's Basalt runtime image from this branch in one command, on a Linux x86_64 host with podman (no GPU
# needed; GNU tar and python3 on the host): run from anywhere inside the checkout,
#   tenvor/build-image.sh [OUTPUT_DIR] [BRIDGE_BINARY [BRIDGE_SOURCE]]
# It pulls the two base images by digest, builds the engine and server from the branch's own tree (the tree minus
# tenvor/ is the engine source; on this branch it equals upstream v0.7.3), and writes OUTPUT_DIR (default
# ../basalt-image-out) with the OCI archive, its SHA-256, the image digest and the build record. Given a static
# linux/amd64 tenvor-engine-bridge binary, it then builds a second image on top of the first (Containerfile.bridge:
# one layer, the bridge as entrypoint) and writes it beside it as bridge-image.oci.tar.
set -euo pipefail

UPSTREAM_COMMIT=fc721dec25adfb0ea7fb1dcbc2bd05c6508599af
UPSTREAM_TREE=4a1ab69b856bb0b51f1d54ad35a2620fba93120d
BUILD_BASE=docker.io/nvidia/cuda@sha256:cd530dd9b42a4866c2480b21cad7db0ff7b9c5b48c36455e7284328922963367
RUNTIME_BASE=docker.io/library/ubuntu@sha256:c1c5d8818eca0a4fd0c6c187d459a7af264e7fbf8561bde85e93be2a3bbc8f4a
EPOCH=1796342400

# podman save stamps the archive's own tar headers with the time of saving; the archive is re-packed with fixed
# headers (sorted names, owner 0, the epoch) so that its SHA-256, like the image digest, depends on the content alone.
save_oci() {  # save_oci IMAGE FILE
  local tmp="${2}.d"; rm -rf "${tmp}" "${2}"; mkdir -p "${tmp}"
  podman save --format oci-archive -o "${2}.raw" "$1"
  tar -xf "${2}.raw" -C "${tmp}"; rm -f "${2}.raw"
  tar --sort=name --mtime="@${EPOCH}" --owner=0 --group=0 --numeric-owner --format=posix \
      --pax-option=exthdr.name=%d/PaxHeaders/%f,delete=atime,delete=ctime -C "${tmp}" -cf "$2" .
  rm -rf "${tmp}"
}

root=$(git rev-parse --show-toplevel)
cd "${root}"
test -z "$(git status --porcelain)" || { echo "the checkout has uncommitted changes; commit them first" >&2; exit 1; }
test "$(git rev-parse "${UPSTREAM_COMMIT}^{tree}")" = "${UPSTREAM_TREE}" || { echo "upstream commit or tree mismatch" >&2; exit 1; }
git merge-base --is-ancestor "${UPSTREAM_COMMIT}" HEAD || { echo "HEAD does not descend from upstream v0.7.3" >&2; exit 1; }

branch_commit=$(git rev-parse HEAD)
source_tree=$(git rev-parse 'HEAD^{tree}')
engine_tree=$(git ls-tree HEAD | grep -v $'\ttenvor$' | git mktree)
if [ "${engine_tree}" = "${UPSTREAM_TREE}" ]; then patched=no; else patched=yes; fi
short=$(printf '%.12s' "${source_tree}")

out=$(realpath -m "${1:-${root}/../basalt-image-out}")
ctx="${out}/context"
rm -rf "${ctx}"; mkdir -p "${ctx}/src"
git archive "${branch_commit}" | tar -x -C "${ctx}/src"
rm -rf "${ctx}/src/tenvor"
cp tenvor/Containerfile.basalt-runtime "${ctx}/"

podman image exists "${BUILD_BASE}" || podman pull "${BUILD_BASE}"
podman image exists "${RUNTIME_BASE}" || podman pull "${RUNTIME_BASE}"

tag="localhost/tenvor-engine-b-runtime:v0.7.3-${short}"
{
  echo "branch commit ${branch_commit}"; echo "source tree ${source_tree}"; echo "engine tree ${engine_tree} (patched: ${patched})"
  echo "upstream ${UPSTREAM_COMMIT} tree ${UPSTREAM_TREE}"; echo "build base ${BUILD_BASE}"; echo "runtime base ${RUNTIME_BASE}"
  echo "podman $(podman --version)"; echo "started $(date -u +%FT%TZ)"
} | tee "${out}/build-identity.txt"

podman build --pull=never --no-cache --format oci --timestamp="${EPOCH}" --identity-label=false \
  --build-arg BASALT_COMMIT="${UPSTREAM_COMMIT}" --build-arg SOURCE_TREE="${source_tree}" \
  --build-arg ENGINE_TREE="${engine_tree}" --build-arg BRANCH_COMMIT="${branch_commit}" \
  --build-arg BUILD_EPOCH="${EPOCH}" \
  -f "${ctx}/Containerfile.basalt-runtime" -t "${tag}" "${ctx}" 2>&1 | tee "${out}/podman-build.log"
test "${PIPESTATUS[0]}" = 0

save_oci "${tag}" "${out}/image.oci.tar"
podman image inspect "${tag}" --format '{{.Id}}' > "${out}/image-id.txt"
podman image inspect "${tag}" --format '{{.Digest}}' > "${out}/image-digest.txt"
( cd "${out}" && sha256sum image.oci.tar > image.oci.tar.sha256 )
echo "finished $(date -u +%FT%TZ)" >> "${out}/build-identity.txt"
echo "image ${tag} id $(cat "${out}/image-id.txt") digest $(cat "${out}/image-digest.txt")"
cat "${out}/image.oci.tar.sha256"

if [ -n "${2:-}" ]; then
  bridge=$(realpath "$2")
  file "${bridge}" | grep -q 'ELF 64-bit LSB executable, x86-64.*statically linked' || { echo "the bridge is not a static linux/amd64 binary" >&2; exit 1; }
  bctx="${out}/bridge-context"; rm -rf "${bctx}"; mkdir -p "${bctx}"
  cp "${bridge}" "${bctx}/tenvor-engine-bridge"; cp "${root}/tenvor/Containerfile.bridge" "${bctx}/"
  bsha=$(sha256sum "${bctx}/tenvor-engine-bridge" | cut -c1-64)
  btag="${tag}-bridge-$(printf '%.12s' "${bsha}")"
  podman build --pull=never --no-cache --format oci --timestamp="${EPOCH}" --identity-label=false \
    --build-arg ENGINE_IMAGE="$(cat "${out}/image-id.txt")" --build-arg BRIDGE_SHA256="${bsha}" \
    --build-arg BRIDGE_SOURCE="${3:-unset}" \
    -f "${bctx}/Containerfile.bridge" -t "${btag}" "${bctx}" 2>&1 | tee "${out}/bridge-podman-build.log"
  save_oci "${btag}" "${out}/bridge-image.oci.tar"
  podman image inspect "${btag}" --format '{{.Id}}' > "${out}/bridge-image-id.txt"
  podman image inspect "${btag}" --format '{{.Digest}}' > "${out}/bridge-image-digest.txt"
  ( cd "${out}" && sha256sum bridge-image.oci.tar > bridge-image.oci.tar.sha256 )
  echo "bridge image ${btag} id $(cat "${out}/bridge-image-id.txt") digest $(cat "${out}/bridge-image-digest.txt") bridge sha256 ${bsha}"
  cat "${out}/bridge-image.oci.tar.sha256"
fi
