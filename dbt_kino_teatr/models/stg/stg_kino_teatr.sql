{{ config(
    materialized='incremental',
    unique_key='id',
    on_schema_change='fail'
) }}

WITH ranked AS (
    SELECT
        id,
        title,
        anons,
        comments_count,
        CASE WHEN comments_count < 5 THEN 0 ELSE 1 END AS is_popular,
        link,
        REPLACE(link, 'https://www.kino-teatr.ru/kino/news/', '') AS link_unique,
        parsed_at,
        image_url,
        REPLACE(image_url, 'https://www.kino-teatr.ru/news', '') AS image_url_unique,
        year,
        month,
        day,
        load_date,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY load_date DESC, parsed_at DESC) AS rn,
        article_date::DATE
    FROM {{ source('raw', 'raw_kino_teatr') }}
    WHERE id IS NOT NULL AND load_date IS NOT NULL
    {% if is_incremental() %}
        AND load_date >= (SELECT COALESCE(MAX(load_date), '1900-01-01') FROM {{ this }})
    {% endif %}

)
SELECT
    id,
    title,
    anons,
    comments_count,
    is_popular,
    link,
    link_unique,
    parsed_at,
    image_url,
    image_url_unique,
    year,
    month,
    day,
    load_date,
    article_date
FROM ranked
WHERE rn = 1