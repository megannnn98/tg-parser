#!/bin/sh
set -eu
mkdir -p "$DAGSTER_HOME"
cp /opt/dagster/dagster.yaml "$DAGSTER_HOME/dagster.yaml"
exec /bin/sh /app/deploy/entrypoint.sh "$@"
