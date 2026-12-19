#!/bin/sh
# Install a fixed Helm version only in the disposable CI job container.
set -eu
version=3.19.0
case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) echo 'Unsupported CI architecture' >&2; exit 1 ;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT HUP INT TERM
archive="helm-v${version}-linux-${arch}.tar.gz"
curl --fail --silent --show-error --location --connect-timeout 10 --max-time 120 --retry 2 --retry-delay 2 --retry-all-errors "https://get.helm.sh/$archive" -o "$work/$archive"
curl --fail --silent --show-error --location --connect-timeout 10 --max-time 120 --retry 2 --retry-delay 2 --retry-all-errors "https://get.helm.sh/$archive.sha256sum" -o "$work/$archive.sha256sum"
(cd "$work" && sha256sum -c "$archive.sha256sum")
tar -xzf "$work/$archive" -C "$work"
install -m 0755 "$work/linux-$arch/helm" /usr/local/bin/helm
