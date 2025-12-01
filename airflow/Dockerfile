# ./airflow/Dockerfile
FROM apache/airflow:2.9.3-python3.12

# Força o PATH antes de qualquer coisa
ENV PATH="/home/airflow/.local/bin:${PATH}"

# Instala Java (necessário pro SparkSubmitHook)
USER root

RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless wget && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*



# Volta pro usuário airflow
USER airflow

# Instala dependências Python
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# NÃO TOCA NO ENTRYPOINT. NUNCA.