#!/bin/sh
set -eu

if [ -z "${SPARK_LOCAL_CORES:-}" ]; then
    echo "SPARK_LOCAL_CORES must be set" >&2
    exit 1
fi

cores=$SPARK_LOCAL_CORES
driver_memory=${SPARK_DRIVER_MEMORY:-4g}
benchmark_mode=${SPARK_BENCHMARK_MODE:-default}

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

set -- \
    --wait \
    --master "local[$cores]" \
    --driver-memory "$driver_memory"

case "$benchmark_mode" in
    default)
        ;;
    baseline)
        set -- "$@" \
            --conf spark.comet.enabled=false \
            --conf spark.memory.offHeap.enabled=true \
            --conf spark.memory.offHeap.size=1g
        ;;
    comet)
        set -- "$@" \
            --conf spark.plugins=org.apache.spark.CometPlugin \
            --conf spark.comet.enabled=true \
            --conf spark.comet.exec.enabled=true \
            --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager \
            --conf spark.memory.offHeap.enabled=true \
            --conf spark.memory.offHeap.size=1g
        ;;
    *)
        echo "SPARK_BENCHMARK_MODE must be default, baseline, or comet" >&2
        exit 1
        ;;
esac

echo "Starting Spark Connect with local[$cores], driver memory $driver_memory, and benchmark mode $benchmark_mode"
exec /opt/spark/sbin/start-connect-server.sh "$@"
