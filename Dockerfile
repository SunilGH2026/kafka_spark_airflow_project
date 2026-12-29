FROM apache/airflow:3.1.0-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow
RUN pip install --no-cache-dir 'pyspark==4.0.0' 'confluent-kafka>=2.6,<3' 'psycopg2-binary>=2.9,<3' 'pandas>=2.0,<3' 'pyarrow>=11,<22'
