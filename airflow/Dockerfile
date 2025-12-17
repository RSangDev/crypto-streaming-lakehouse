# ./airflow/Dockerfile
FROM apache/airflow:2.9.3-python3.12

# ----------------------------------------------------
# 0. Variáveis de ambiente essenciais
# ----------------------------------------------------
ENV SPARK_VERSION=4.0.1
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:/home/airflow/.local/bin:${PATH}"

# ----------------------------------------------------
# 1. Instala Java + utilitários
# ----------------------------------------------------
USER root

RUN apt-get update && \
    apt-get install -y \
        openjdk-17-jre-headless \
        wget \
        curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# ----------------------------------------------------
# 2. Instala Spark (BINÁRIO, não pyspark)
# ----------------------------------------------------
RUN curl -L https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    | tar -xz -C /opt && \
    mv /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark && \
    chmod -R 755 /opt/spark

# ----------------------------------------------------
# 3. Remove pyspark (Airflow NÃO deve usar pyspark)
# ----------------------------------------------------
RUN pip uninstall -y pyspark || true

# ----------------------------------------------------
# 4. Volta para o usuário airflow e instala deps do projeto
# ----------------------------------------------------
USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# ❗ NÃO TOQUE NO ENTRYPOINT
