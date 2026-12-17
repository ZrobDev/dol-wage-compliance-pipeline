with deduplicated as (
    select
        case_id,
        trim(json_extract_string(payload, 'trade_nm')) as trade_name,
        trim(json_extract_string(payload, 'legal_name')) as legal_name,
        trim(json_extract_string(payload, 'cty_nm')) as city,
        nullif(upper(trim(json_extract_string(payload, 'st_cd'))), '') as state_code,
        trim(json_extract_string(payload, 'zip_cd')) as zip_code,
        trim(json_extract_string(payload, 'naic_cd')) as naics_code,
        -- Digits only; null, empty or one-digit codes become UNKNOWN.
        case
            when length(coalesce(regexp_replace(json_extract_string(payload, 'naic_cd'), '[^0-9]', '', 'g'), '')) < 2
                then 'UNKNOWN'
            else regexp_replace(json_extract_string(payload, 'naic_cd'), '[^0-9]', '', 'g')
        end as naics_key,
        trim(json_extract_string(payload, 'naics_code_description')) as naics_description,
        -- Findings cannot end after the record was published. The full load holds exactly one
        -- such row, an end date in the year 3021 (a typo outside dim_date). The bound is the
        -- record's own load_dt, not current_date(): it doesn't drift with the calendar or the
        -- session time zone, so a typo like 2027 for 2017 stays null after 2027 arrives.
        case
            when try_cast(json_extract_string(payload, 'findings_start_date') as date) > load_dt::date then null
            else try_cast(json_extract_string(payload, 'findings_start_date') as date)
        end as findings_start_date,
        case
            when try_cast(json_extract_string(payload, 'findings_end_date') as date) > load_dt::date then null
            else try_cast(json_extract_string(payload, 'findings_end_date') as date)
        end as findings_end_date,
        case
            -- Measured domain: N/A, R (repeat), W (willful), RW (repeat and willful).
            when upper(trim(json_extract_string(payload, 'flsa_repeat_violator'))) in ('R', 'RW') then true
            else false
        end as is_flsa_repeat_violator,
        try_cast(json_extract_string(payload, 'case_violtn_cnt') as bigint) as case_violations,
        try_cast(json_extract_string(payload, 'ee_violtd_cnt') as bigint) as employees_violated,
        try_cast(json_extract_string(payload, 'bw_atp_amt') as decimal(18, 2)) as back_wages_agreed,
        try_cast(json_extract_string(payload, 'ee_atp_cnt') as bigint) as employees_due_back_wages,
        try_cast(json_extract_string(payload, 'cmp_assd') as decimal(18, 2)) as cmp_assessed,
        load_dt,
        loaded_at,
        source_file
    from {{ ref('base_whd__enforcement') }}
)

select
    case_id,
    trade_name,
    legal_name,
    city,
    state_code,
    zip_code,
    naics_code,
    naics_key,
    naics_description,
    findings_start_date,
    findings_end_date,
    is_flsa_repeat_violator,
    case_violations,
    employees_violated,
    back_wages_agreed,
    employees_due_back_wages,
    cmp_assessed,
    load_dt,
    loaded_at,
    source_file
from deduplicated
