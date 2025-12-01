#!/bin/bash
set -e

echo "Aguardando Postgres..."
until pg_isready -h postgres -p 5432 -U airflow 2>/dev/null; do
  sleep 3
done

echo "Rodando migrações..."
airflow db migrate

echo "Criando usuário admin..."
airflow users create \
  --username admin \
  --password admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com || echo "Usuário já existe"

echo "Airflow inicializado!"