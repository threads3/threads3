#!/bin/sh
set -eu
exec python3 "$(dirname "$0")/update-model-catalog.py" "$@"
