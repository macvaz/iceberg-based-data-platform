#!/bin/sh
set -eu

if [ -z "${SPARK_LOCAL_CORES:-}" ]; then
    echo "SPARK_LOCAL_CORES must be set" >&2
    exit 1
fi

cores=$SPARK_LOCAL_CORES
driver_memory=${SPARK_DRIVER_MEMORY:-4g}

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

echo "Starting Spark Connect with local[$cores] and driver memory $driver_memory"
exec /opt/spark/sbin/start-connect-server.sh \
    --wait \
    --master "local[$cores]" \
    --driver-memory "$driver_memory"
