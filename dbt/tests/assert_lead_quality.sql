-- Custom singular test: assert data quality gate before SageMaker inference.
-- This query must return 0 rows to pass. Any rows returned = test failure
-- which causes the Airflow dbt_test_quality task to fail and halt the DAG.

-- Failure conditions:
--   1. Null-rate on key features exceeds threshold (var: max_null_pct)
--   2. No leads ingested in the last 24 hours (stale pipeline)
--   3. Engagement score is negative (data corruption sentinel)

with quality_checks as (

    select 'high_null_rate_engagement_score' as check_name,
           count(*) as failing_rows
    from {{ ref('leads_enriched') }}
    where engagement_score is null

    union all

    select 'no_recent_leads' as check_name,
           case when count(*) = 0 then 1 else 0 end
    from {{ ref('leads_enriched') }}
    where mart_refreshed_at >= dateadd('hour', -24, current_timestamp())

    union all

    select 'negative_engagement_score' as check_name,
           count(*)
    from {{ ref('leads_enriched') }}
    where engagement_score < 0

    union all

    select 'duplicate_lead_ids' as check_name,
           count(*) - count(distinct lead_id)
    from {{ ref('leads_enriched') }}
)

select *
from quality_checks
where failing_rows > 0
