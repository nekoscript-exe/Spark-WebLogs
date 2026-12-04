ARG SPARK_WEBLOGS_BASE=apache/spark:3.5.8-scala2.12-java17-python3-ubuntu@sha256:dbe5f3b3926b01fa0b818ae8463c2994bfd2945d8db96d2337e23dc62d6fa73d
FROM ${SPARK_WEBLOGS_BASE}
USER root
COPY requirements.txt /opt/weblogs/requirements.txt
RUN python3 -m pip install --disable-pip-version-check --no-cache-dir -r /opt/weblogs/requirements.txt
ENV PYTHONPATH=/proyecto:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /proyecto
USER 1000:1000
