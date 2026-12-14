-- Medicare enrollment by county: one row per county (or county equivalent)
-- per month since January 2013. Excludes CMS's per-state 'Unknown' county
-- rows (FIPS codes ending in 999), which have no geography to map.

with enrollment as (

    select * from {{ ref('stg_cms__monthly_enrollment') }}
    where geo_level = 'County'
      and not is_annual
      and fips_code not like '%999'

)

select
    report_date,
    year,
    month,
    state,
    state_name,
    county,
    fips_code,
    total_beneficiaries,
    original_medicare_beneficiaries,
    medicare_advantage_beneficiaries,
    dual_eligible_beneficiaries,
    part_d_beneficiaries,
    {{ pct('medicare_advantage_beneficiaries', 'total_beneficiaries') }} as ma_penetration_rate,
    {{ pct('original_medicare_beneficiaries', 'total_beneficiaries') }} as original_medicare_rate
from enrollment
