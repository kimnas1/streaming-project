FROM apache/spark:4.3.0-python3

USER root

# Resolve the Kafka connector once at build time and put the jars on the
# default classpath, so driver and executors need no network at runtime.
RUN mkdir -p /tmp/ivy /data && \
    echo "from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').getOrCreate().stop()" > /tmp/noop.py && \
    /opt/spark/bin/spark-submit \
        --conf spark.jars.ivy=/tmp/ivy \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
        /tmp/noop.py && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    rm -rf /tmp/ivy /tmp/noop.py && \
    chown -R spark:spark /data

COPY market_stream.py /opt/spark-apps/market_stream.py

USER spark
