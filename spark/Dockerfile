# Apache Spark with Delta Lake support
FROM apache/spark:3.5.0

USER root

# Install Python dependencies for Delta Lake
RUN pip install --no-cache-dir \
    delta-spark==3.0.0

# Create ivy2 cache directory with proper permissions for spark user
RUN mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && \
    chown -R spark:spark /home/spark/.ivy2

USER spark

WORKDIR /opt/spark/work-dir
