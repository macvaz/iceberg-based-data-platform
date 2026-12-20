FROM apache/spark:4.1.1

ARG ICEBERG_VERSION=1.11.0
ARG COMET_VERSION=1.2.0
ARG SPARK_MAJOR=4.1
ARG SCALA=2.13

USER root

# Runtime de Iceberg para Spark 4.1 (Scala 2.13)
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA}-${ICEBERG_VERSION}.jar /opt/spark/jars/

# Opcional: soporte S3 (para catálogos/warehouses en AWS o MinIO)
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/

# Optional benchmark engine for Spark 4.1 (Scala 2.13); installed but not enabled by default.
ADD https://repo1.maven.org/maven2/org/apache/datafusion/comet-spark-spark${SPARK_MAJOR}_${SCALA}/${COMET_VERSION}/comet-spark-spark${SPARK_MAJOR}_${SCALA}-${COMET_VERSION}.jar /opt/spark/jars/

RUN chmod 644 /opt/spark/jars/iceberg-*.jar \
 && chmod 644 /opt/spark/jars/comet-*.jar \
 && mkdir -p /warehouse && chown spark:spark /warehouse

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY start-connect-server.sh /opt/spark/start-connect-server.sh

RUN chmod 755 /opt/spark/start-connect-server.sh

USER spark
