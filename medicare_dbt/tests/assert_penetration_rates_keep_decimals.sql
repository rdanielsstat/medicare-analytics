-- Regression guard: on Redshift a bare ::numeric is NUMERIC(18,0), which once
-- rounded every penetration rate to a whole number. With 100+ months of
-- national data, at least some rates must have a fractional part.
-- Returns a row (= test failure) if none do.
with national as (
    select ma_penetration_rate from {{ ref('mart_enrollment_national') }}
)
select count(*) as months_checked
from national
having count(*) > 10
   and sum(case when ma_penetration_rate <> round(ma_penetration_rate) then 1 else 0 end) = 0
