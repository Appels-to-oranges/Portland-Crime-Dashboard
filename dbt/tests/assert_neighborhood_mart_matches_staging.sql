-- Aggregating must not lose or duplicate offenses.
with mart as (
  select sum(offense_count) as total from {{ ref("mart_offense_monthly_neighborhood") }}
),
staging as (
  select sum(coalesce(offense_count, 0)) as total
  from {{ ref("stg_portland_offenses") }}
  where report_month_year is not null
)
select mart.total as mart_total, staging.total as staging_total
from mart cross join staging
where mart.total is distinct from staging.total
