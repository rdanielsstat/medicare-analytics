-- National Medicare enrollment: one row per month since January 2013.

with enrollment as (

    select * from {{ ref('stg_cms__monthly_enrollment') }}
    where geo_level = 'National'
      and not is_annual

)

select
    report_date,
    year,
    month,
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
