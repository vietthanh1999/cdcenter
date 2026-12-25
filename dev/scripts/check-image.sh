#!/bin/sh
# Smoke test a CDConnector image. Usage: check-image.sh <image>
set -eu

image=${1:?usage: check-image.sh <image>}
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
container=

remove_container() {
	if [ -n "$container" ]; then docker rm -f "$container" >/dev/null; fi
}
trap remove_container EXIT

fail() {
	echo "image check failed: $1" >&2
	exit 1
}

user=$(docker image inspect --format '{{.Config.User}}' "$image")
[ "$user" = 65532:65532 ] || fail "expected user 65532:65532, got '$user'"

docker run --rm "$image" --help >/dev/null || fail "--help did not run"

output=$(docker run --rm --read-only --cap-drop ALL --network none \
	-e POSTGRES_DSN=postgres://localhost/commerce \
	-v "$root/configs/example.yaml:/etc/cdconnector/config.yaml:ro" "$image")
case $output in
*"Configuration validated. Connectors: 1."*) ;;
*) fail "mounted configuration was not validated: $output" ;;
esac

status=0
output=$(docker run --rm "$image" 2>&1) || status=$?
[ "$status" -eq 1 ] || fail "missing configuration exited with $status: $output"
case $output in
*/etc/cdconnector/config.yaml*) ;;
*) fail "missing configuration error does not name the file: $output" ;;
esac

container=$(docker create "$image")
files=$(docker export "$container" | tar -tf -)
echo "$files" | grep -qx 'etc/ssl/certs/ca-certificates.crt' || fail "CA certificates are missing"
if echo "$files" | grep -Eq '^(usr/)?bin/(ba|da)?sh$'; then fail "image contains a shell"; fi

echo "Image $image passed the smoke test."
