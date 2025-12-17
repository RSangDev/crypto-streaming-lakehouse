# ./spark/Dockerfile — usa binários oficiais do Apache Spark (sem Bitnami)
FROM eclipse-temurin:17-jdk

ARG SPARK_VERSION=4.0.1
ARG HADOOP_VERSION=3

ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH

RUN apt-get update && apt-get install -y curl python3 tar wget gnupg ca-certificates \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Baixa e extrai o Spark pré-compilado com Hadoop
RUN curl -fsSL -o /tmp/spark.tgz "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
 && mkdir -p /opt && tar -xzf /tmp/spark.tgz -C /opt \
 && mv /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} ${SPARK_HOME} \
 && rm /tmp/spark.tgz

# Copia seus jars, jobs e schemas (se existirem)
#COPY jars/ ${SPARK_HOME}/jars/
COPY ../external-jars/ ${SPARK_HOME}/jars/
COPY jobs/ /opt/spark/jobs/
COPY schemas/ /opt/spark/schemas/

# Cria um usuário não-root
RUN useradd -ms /bin/bash sparkuser && chown -R sparkuser:sparkuser ${SPARK_HOME} /opt/spark
USER sparkuser
WORKDIR ${SPARK_HOME}

# Expor portas (opcionais, mapeadas no compose)
EXPOSE 7077 8080

# Nota: não definimos CMD aqui — o compose usará start-master/start-worker
