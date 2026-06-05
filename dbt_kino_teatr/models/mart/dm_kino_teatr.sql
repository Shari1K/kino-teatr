{{ config(
    materialized='table',
    schema='dm'
) }}

SELECT
    id,
    title,
    comments_count,
    link_unique,
    image_url_unique,
    year,
    month,
    day,
    parsed_at,
    load_date,
    article_date
FROM {{ ref('stg_kino_teatr') }}