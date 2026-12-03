#!/bin/sh
set -eu
mkdir -p "$DAGSTER_HOME"
cp /opt/dagster/dagster.yaml "$DAGSTER_HOME/dagster.yaml"
exec /app/deploy/entrypoint.sh "$@"
