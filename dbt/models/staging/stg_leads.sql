-- Staging model: clean and type-cast the raw leads landing table.
-- Source: RAW.LEADS (populated by Airflow COPY INTO from S3)
-- Output: STAGING.STG_LEADS (view, rebuilt on every dbt run)

with source as (
    select * from {{ source('raw', 'leads') }}
),

renamed as (
    select
        -- identifiers
        trim(lead_id)                                          as lead_id,
        trim(lower(email))                                     as email,

        -- demographics
        trim(first_name)                                       as first_name,
        trim(last_name)                                        as last_name,
        try_cast(age as integer)                               as age,
        trim(country)                                          as country,
        trim(industry)                                         as industry,
        trim(job_title)                                        as job_title,

        -- engagement signals
        try_cast(page_views as integer)                        as page_views,
        try_cast(email_opens as integer)                       as email_opens,
        try_cast(form_submissions as integer)                  as form_submissions,
        try_cast(demo_requested as boolean)                    as demo_requested,
        try_cast(trial_started as boolean)                     as trial_started,

        -- timestamps
        try_to_timestamp(created_at, 'YYYY-MM-DD HH24:MI:SS') as created_at,
        try_to_timestamp(updated_at, 'YYYY-MM-DD HH24:MI:SS') as updated_at,

        -- pipeline metadata
        current_timestamp()                                    as dbt_loaded_at

    from source
    where lead_id is not null
      and email    is not null
)

select * from renamed
