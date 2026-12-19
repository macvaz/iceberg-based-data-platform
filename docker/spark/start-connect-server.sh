#!/bin/sh
set -eu

if [ -n "${SPARK_LOCAL_CORES:-}" ]; then
    cores=$SPARK_LOCAL_CORES
else
    available_cores=$(nproc)
    cores=$(((available_cores + 1) / 2))
fi

case "$cores" in
    ''|*[!0-9]*)
        echo "SPARK_LOCAL_CORES must be a positive integer" >&2
        exit 1
        ;;
esac

if [ "$cores" -lt 1 ]; then
    echo "SPARK_LOCAL_CORES must be a positive integer" >&2
    exit 1
fi

echo "Starting Spark Connect with local[$cores]"
exec /opt/spark/sbin/start-connect-server.sh --wait --master "local[$cores]"
