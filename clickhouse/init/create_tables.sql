-- Создаём таблицу-источник, которая читает данные из PostgreSQL
CREATE TABLE IF NOT EXISTS dm_kino_teatr_from_pg
(
    id                Int64,
    title             String,
    comments_count    Int64,
    link_unique       String,
    image_url_unique  String,
    year              Int16,
    month             Int8,
    day               Int8,
    parsed_at         DateTime,
    load_date         Date,
    article_date      Date
)
ENGINE = PostgreSQL('postgres:5432', 'airflow', 'dm_kino_teatr', 'airflow', 'airflow', 'dm');

-- Создаём реплицируемую таблицу на кластере
CREATE TABLE IF NOT EXISTS dm_kino_teatr ON CLUSTER kino_cluster
(
    id Int64,
    title String,
    comments_count Int64,
    link_unique String,
    image_url_unique String,
    year Int16,
    month Int8,
    day Int8,
    parsed_at DateTime,
    load_date Date,
    article_date Date
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/dm_kino_teatr',
    '{replica}',
    load_date
)
PARTITION BY toYYYYMM(article_date)
ORDER BY (id, article_date);

-- Создаём распределённую(distributed) таблицу на кластере
CREATE TABLE IF NOT EXISTS dm_kino_teatr_distributed ON CLUSTER kino_cluster
AS dm_kino_teatr
ENGINE = Distributed(
    'kino_cluster',
    'default',
    'dm_kino_teatr',
    modulo(id, 2)
);
-- Для тестов шардов и репликации

-- Вставка данных
--INSERT INTO dm_kino_teatr_distributed
--SELECT * FROM dm_kino_teatr_from_pg LIMIT 20;

--Очистка таблиц
--TRUNCATE TABLE dm_kino_teatr ON CLUSTER kino_cluster;

--Удаление таблиц
--DROP TABLE IF EXISTS dm_kino_teatr ON CLUSTER kino_cluster SYNC;
--DROP TABLE IF EXISTS dm_kino_teatr_distributed ON CLUSTER kino_cluster SYNC;

--Для диагностики работы кластера
--SELECT * FROM system.clusters WHERE cluster = 'kino_cluster'

--Проверка макроса
--SELECT * FROM system.macros