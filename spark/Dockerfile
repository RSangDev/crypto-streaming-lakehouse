# Use imagem oficial como base — já tem Spark instalado em /opt/spark
FROM apache/spark:4.0.1-scala2.13-java21-python3-ubuntu

ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH

# Troca para root para instalar pacotes (se necessário; remova esse bloco se não precisar de curl/etc.)
USER root
RUN apt-get update && apt-get install -y curl wget gnupg ca-certificates \
    && apt-get clean && rm -rf /var/lib/apt/lists/*\
    && pip install --no-cache-dir delta-spark==4.0.0

# Copia seus jars, jobs e schemas (paths relativos à raiz do contexto)
COPY external-jars/ ${SPARK_HOME}/jars/
COPY spark/jobs/ /opt/spark/jobs/
COPY spark/schemas/ /opt/spark/schemas/

# Ajusta permissões para o user não-root (UID 185 da base)
RUN chown -R 185:185 ${SPARK_HOME}/jars /opt/spark/jobs /opt/spark/schemas \
    && chmod -R 755 ${SPARK_HOME}/bin ${SPARK_HOME}/jars

# Volta para o user não-root da base oficial
USER 185
WORKDIR ${SPARK_HOME}

# Expor portas (opcionais, mapeadas no compose)
EXPOSE 7077 8080