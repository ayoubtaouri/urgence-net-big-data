FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps bash \
    && ln -s "$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" /opt/java \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.3 jupyterlab==4.2.5 boto3==1.35.54 \
    kafka-python==2.0.2 delta-spark==3.2.0 graphframes-py==0.9.3 \
    networkx==3.4.2 matplotlib==3.9.2

ENV JAVA_HOME=/opt/java
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
WORKDIR /workspace
