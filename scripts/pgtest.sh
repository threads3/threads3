#!/usr/bin/env bash
# pgtest.sh — spin up a throwaway PostgreSQL cluster in a temp dir, run the
# Postgres store adapter tests and the runtime suite against it, then stop
# and delete the cluster. The server listens on a Unix socket inside the
# temp dir only — no TCP port is needed or claimed.
set -euo pipefail

# A server given by the caller (CI service container): test against it.
if [ -n "${THREADS3_PG_DSN:-}" ]; then
    cd "$(dirname "$0")/.."
    exec go test -race -count=1 ./integrations/store/postgres/ ./runtime/ "$@"
fi

PGBIN="${PGBIN:-/opt/homebrew/opt/postgresql@17/bin}"
if [ ! -x "$PGBIN/initdb" ]; then
    PGBIN="$(dirname "$(command -v initdb)")"
fi
if [ -z "$PGBIN" ] || [ ! -x "$PGBIN/initdb" ]; then
    echo "pgtest: initdb not found (set PGBIN)" >&2
    exit 1
fi

PGDATA="$(mktemp -d /tmp/threads3-pg.XXXXXX)"
PORT="${PGPORT:-55432}"
# A valid, simple locale: this environment may export an LC_ALL that PG
# rejects ("postmaster became multithreaded during startup").
export LC_ALL=C
# pgx resolves a host path to a Unix socket; the port only names the
# socket file (.s.PGSQL.<port>), which lives inside $PGDATA.
export THREADS3_PG_DSN="host=$PGDATA port=$PORT user=postgres dbname=postgres sslmode=disable"

cleanup() {
    "$PGBIN/pg_ctl" -D "$PGDATA" -m fast stop >/dev/null 2>&1 || true
    rm -rf "$PGDATA"
}
trap cleanup EXIT

"$PGBIN/initdb" -D "$PGDATA" -A trust -U postgres --locale=C >/dev/null
"$PGBIN/pg_ctl" -D "$PGDATA" -l "$PGDATA/log" \
    -o "-p $PORT -k $PGDATA -c listen_addresses=''" start >/dev/null

cd "$(dirname "$0")/.."
go test -race -count=1 ./integrations/store/postgres/ ./runtime/ "$@"
