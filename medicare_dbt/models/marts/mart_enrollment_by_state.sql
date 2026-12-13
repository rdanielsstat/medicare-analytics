-- Medicare enrollment by state and territory: one row per state per month
-- since January 2013. Excludes CMS's 'UK' (unknown) and 'FO' (foreign and
-- other outlying areas) rows, which have no geography to map.

with enrollment as (

    select * from {{ ref('stg_cms__monthly_enrollment') }}
    where geo_level = 'State'
      and not is_annual
      and state not in ('UK', 'FO')

)

select
    report_date,
    year,
    month,
    state,
    state_name,
    fips_code,
    total_beneficiaries,
    original_medicare_beneficiaries,
    medicare_advantage_beneficiaries,
    aged_beneficiaries,
    disabled_beneficiaries,
    male_beneficiaries,
    female_beneficiaries,
    dual_eligible_beneficiaries,
    part_d_beneficiaries,
    {{ pct('medicare_advantage_beneficiaries', 'total_beneficiaries') }} as ma_penetration_rate,
    {{ pct('original_medicare_beneficiaries', 'total_beneficiaries') }} as original_medicare_rate
from enrollment
