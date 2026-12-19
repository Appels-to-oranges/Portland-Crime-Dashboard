-- Precipitation is a single citywide value per month. The API relies on this when it
-- takes max() of the repeated column.
select month_start
from {{ ref("mart_offense_monthly_zcta") }}
group by month_start
having count(distinct month_total_precip_mm) > 1
