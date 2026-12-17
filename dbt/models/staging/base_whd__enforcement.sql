{{ config(materialized='table') }}

-- One row per case: the newest raw version. Raw is append-only and holds every version the
-- source published (a changed page loads under a new name), so every staging model reads the
-- survivor from here.
select
    payload,
    try_cast(json_extract_string(payload, 'case_id') as bigint) as case_id,
    try_cast(json_extract_string(payload, 'load_dt') as timestamp) as load_dt,
    loaded_at,
    source_file
from {{ source('whd', 'whd_enforcement') }}
qualify row_number() over (
    partition by case_id
    order by load_dt desc nulls last, loaded_at desc, source_file desc, file_row desc
) = 1
