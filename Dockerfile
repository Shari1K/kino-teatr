FROM apache/airflow:2.9.2-python3.10

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    build-essential \
    postgresql-client \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Копируем и устанавливаем Python-зависимости
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Копируем dbt-проект и устанавливаем зависимости dbt
COPY --chown=airflow:airflow ./dbt_kino_teatr /opt/airflow/dbt_kino_teatr
RUN cd /opt/airflow/dbt_kino_teatr && dbt deps