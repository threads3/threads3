#!/usr/bin/env bash
# mysqltest.sh — start a throwaway MySQL 8.4 container (podman or docker),
# run the MySQL store adapter tests and the engine suite against it, then
# remove the container. The server only listens on 127.0.0.1.
set -euo pipefail

if [ $# -eq 0 ]; then
    set -- ./...
fi
# A server given by the caller (CI service container): test against it.
if [ -n "${THREADS3_MYSQL_DSN:-}" ]; then
    cd "$(dirname "$0")/../integrations/store/mysql"
    exec go test -race -count=1 "$@"
fi

ENGINE="${CONTAINER_ENGINE:-$(command -v podman || command -v docker || true)}"
if [ -z "$ENGINE" ]; then
    echo "mysqltest: podman or docker required" >&2
    exit 1
fi
PORT="${MYSQL_TEST_PORT:-53306}"
PW="t3test-$RANDOM$RANDOM"
NAME="threads3-mysqltest-$$"
cleanup() { "$ENGINE" rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

"$ENGINE" run -d --rm --name "$NAME" -e MYSQL_ROOT_PASSWORD="$PW" \
    -p "127.0.0.1:$PORT:3306" docker.io/library/mysql:8.4 >/dev/null
for i in $(seq 1 90); do
    if "$ENGINE" exec "$NAME" mysql -uroot -p"$PW" -h127.0.0.1 -e 'SELECT 1' >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
export THREADS3_MYSQL_DSN="root:$PW@tcp(127.0.0.1:$PORT)/"
cd "$(dirname "$0")/../integrations/store/mysql"
go test -race -count=1 "$@"
