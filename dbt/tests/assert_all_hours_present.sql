-- Every hour of the day should have offenses. Catches time formats the parser drops,
-- such as the 12am hour arriving as "0" or "30".
select h.hour
from generate_series(0, 23) as h(hour)
left join {{ ref("int_offense_by_hour") }} o on o.occur_hour = h.hour
group by h.hour
having count(o.occur_hour) = 0
