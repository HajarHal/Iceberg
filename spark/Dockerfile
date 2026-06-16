# Spark image with Iceberg + Nessie + AWS(S3) jars baked in.
# Versions are a known-compatible set; change all three together if you bump them.
FROM apache/spark:3.5.1

USER root

ENV ICEBERG_VERSION=1.6.1 \
    NESSIE_VERSION=0.99.0 \
    SCALA_VERSION=2.12 \
    MAVEN=https://repo1.maven.org/maven2

# Three self-contained (shaded) jars are all that's needed:
#   iceberg-spark-runtime : Iceberg + Spark integration + NessieCatalog wiring
#   iceberg-aws-bundle    : S3FileIO + bundled AWS SDK (for MinIO)
#   nessie-spark-extensions : Nessie client + CREATE/MERGE BRANCH SQL syntax
RUN set -eux; cd /opt/spark/jars; \
    curl -fSL -o iceberg-spark-runtime.jar \
      "${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_${SCALA_VERSION}-${ICEBERG_VERSION}.jar"; \
    curl -fSL -o iceberg-aws-bundle.jar \
      "${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fSL -o nessie-spark-extensions.jar \
      "${MAVEN}/org/projectnessie/nessie-integrations/nessie-spark-extensions-3.5_${SCALA_VERSION}/${NESSIE_VERSION}/nessie-spark-extensions-3.5_${SCALA_VERSION}-${NESSIE_VERSION}.jar"

# Python libs for the multi-engine read job (PyIceberg + DuckDB) run from this image too.
RUN pip install --no-cache-dir pyiceberg[s3fs]==0.7.1 duckdb==1.1.3 pyarrow pandas numpy

USER 185
WORKDIR /app
