with staging as (
    select * from {{ ref('stg_medicare_enrollment') }}
),
by_state as (
    select
        year,
        state,
        state_name,
        fips_code,
        total_beneficiaries,
        original_medicare_benes,
        medicare_advantage_benes,
        aged_beneficiaries,
        disabled_beneficiaries,
        male_beneficiaries,
        female_beneficiaries,
        {{ pct('medicare_advantage_benes', 'total_beneficiaries') }} as ma_penetration_rate,
        {{ pct('original_medicare_benes', 'total_beneficiaries') }} as ffs_penetration_rate
    from staging
    where bene_geo_lvl = 'State'
    and month = 'Year'
    and state != 'UK'
)
select * from by_state
order by year, state