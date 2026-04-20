-- Mart model: enriched leads ready for SageMaker batch inference.
-- Materialised as a TABLE so SageMaker can read it directly or
-- the Airflow task can UNLOAD it to S3 before triggering the transform.

with staged as (
    select * from {{ ref('stg_leads') }}
),

engagement_scored as (
    select
        *,

        -- Simple hand-crafted engagement score used as a feature
        (
            coalesce(page_views,       0) * 1.0
          + coalesce(email_opens,      0) * 2.0
          + coalesce(form_submissions, 0) * 5.0
          + case when demo_requested  then 10.0 else 0.0 end
          + case when trial_started   then 20.0 else 0.0 end
        ) as engagement_score,

        -- Recency: days since first touch
        datediff('day', created_at, current_timestamp()) as days_since_created,

        -- Lead age bucket for stratified analysis
        case
            when datediff('day', created_at, current_timestamp()) <=  7 then 'hot'
            when datediff('day', created_at, current_timestamp()) <= 30 then 'warm'
            else 'cold'
        end as lead_temperature

    from staged
),

final as (
    select
        lead_id,
        email,
        first_name,
        last_name,
        age,
        country,
        industry,
        job_title,
        page_views,
        email_opens,
        form_submissions,
        demo_requested,
        trial_started,
        engagement_score,
        days_since_created,
        lead_temperature,
        created_at,
        current_timestamp() as mart_refreshed_at
    from engagement_scored
    -- Only pass leads from the configured lookback window to inference
    where days_since_created <= {{ var('lookback_days') }}
)

select * from final
