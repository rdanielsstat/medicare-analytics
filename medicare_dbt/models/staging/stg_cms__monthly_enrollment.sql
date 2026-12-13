-- One row per geography per month, plus CMS's annual person-year rows, with
-- readable column names. Counts are cast to BIGINT; suppressed counts stay null.
-- All geography levels are kept; marts filter to the grain they need.

with source as (

    select * from {{ source('cms', 'medicare_monthly_enrollment') }}

),

renamed as (

    select
        cast(year as integer)                                        as year,
        month,
        {{ month_number('month') }}                                  as month_number,
        month = 'Year'                                               as is_annual,
        bene_geo_lvl                                                 as geo_level,
        nullif(bene_state_abrvtn, '')                                as state,
        nullif(bene_state_desc, '')                                  as state_name,
        case
            when bene_geo_lvl = 'County' then bene_county_desc
        end                                                          as county,
        nullif(bene_fips_cd, '')                                     as fips_code,
        cast(tot_benes as bigint)                                    as total_beneficiaries,
        cast(orgnl_mdcr_benes as bigint)                             as original_medicare_beneficiaries,
        cast(ma_and_oth_benes as bigint)                             as medicare_advantage_beneficiaries,
        cast(aged_tot_benes as bigint)                               as aged_beneficiaries,
        cast(aged_esrd_benes as bigint)                              as aged_esrd_beneficiaries,
        cast(aged_no_esrd_benes as bigint)                           as aged_no_esrd_beneficiaries,
        cast(dsbld_tot_benes as bigint)                              as disabled_beneficiaries,
        cast(dsbld_esrd_and_esrd_only_benes as bigint)               as disabled_esrd_beneficiaries,
        cast(dsbld_no_esrd_benes as bigint)                          as disabled_no_esrd_beneficiaries,
        cast(male_tot_benes as bigint)                               as male_beneficiaries,
        cast(female_tot_benes as bigint)                             as female_beneficiaries,
        cast(white_tot_benes as bigint)                              as white_beneficiaries,
        cast(black_tot_benes as bigint)                              as black_beneficiaries,
        cast(api_tot_benes as bigint)                                as asian_pacific_islander_beneficiaries,
        cast(hspnc_tot_benes as bigint)                              as hispanic_beneficiaries,
        cast(natind_tot_benes as bigint)                             as american_indian_alaska_native_beneficiaries,
        cast(othr_tot_benes as bigint)                               as other_race_beneficiaries,
        cast(age_lt_25_benes as bigint)                              as age_under_25_beneficiaries,
        cast(age_25_to_44_benes as bigint)                           as age_25_to_44_beneficiaries,
        cast(age_45_to_64_benes as bigint)                           as age_45_to_64_beneficiaries,
        cast(age_65_to_69_benes as bigint)                           as age_65_to_69_beneficiaries,
        cast(age_70_to_74_benes as bigint)                           as age_70_to_74_beneficiaries,
        cast(age_75_to_79_benes as bigint)                           as age_75_to_79_beneficiaries,
        cast(age_80_to_84_benes as bigint)                           as age_80_to_84_beneficiaries,
        cast(age_85_to_89_benes as bigint)                           as age_85_to_89_beneficiaries,
        cast(age_90_to_94_benes as bigint)                           as age_90_to_94_beneficiaries,
        cast(age_gt_94_benes as bigint)                              as age_over_94_beneficiaries,
        cast(dual_tot_benes as bigint)                               as dual_eligible_beneficiaries,
        cast(full_dual_tot_benes as bigint)                          as full_dual_beneficiaries,
        cast(part_dual_tot_benes as bigint)                          as partial_dual_beneficiaries,
        cast(nodual_tot_benes as bigint)                             as medicare_only_beneficiaries,
        cast(qmb_only_benes as bigint)                               as qmb_only_beneficiaries,
        cast(qmb_plus_benes as bigint)                               as qmb_plus_beneficiaries,
        cast(slmb_only_benes as bigint)                              as slmb_only_beneficiaries,
        cast(slmb_plus_benes as bigint)                              as slmb_plus_beneficiaries,
        cast(qdwi_qi_benes as bigint)                                as qdwi_qi_beneficiaries,
        cast(othr_full_dual_mdcd_benes as bigint)                    as other_full_dual_beneficiaries,
        cast(a_b_tot_benes as bigint)                                as part_a_and_b_beneficiaries,
        cast(a_b_orgnl_mdcr_benes as bigint)                         as part_a_and_b_original_medicare_beneficiaries,
        cast(a_b_ma_and_oth_benes as bigint)                         as part_a_and_b_medicare_advantage_beneficiaries,
        cast(a_tot_benes as bigint)                                  as part_a_beneficiaries,
        cast(a_orgnl_mdcr_benes as bigint)                           as part_a_original_medicare_beneficiaries,
        cast(a_ma_and_oth_benes as bigint)                           as part_a_medicare_advantage_beneficiaries,
        cast(b_tot_benes as bigint)                                  as part_b_beneficiaries,
        cast(b_orgnl_mdcr_benes as bigint)                           as part_b_original_medicare_beneficiaries,
        cast(b_ma_and_oth_benes as bigint)                           as part_b_medicare_advantage_beneficiaries,
        cast(prscrptn_drug_tot_benes as bigint)                      as part_d_beneficiaries,
        cast(prscrptn_drug_pdp_benes as bigint)                      as part_d_pdp_beneficiaries,
        cast(prscrptn_drug_mapd_benes as bigint)                     as part_d_mapd_beneficiaries,
        cast(prscrptn_drug_deemed_eligible_full_lis_benes as bigint) as part_d_lis_deemed_beneficiaries,
        cast(prscrptn_drug_full_lis_benes as bigint)                 as part_d_lis_full_beneficiaries,
        cast(prscrptn_drug_partial_lis_benes as bigint)              as part_d_lis_partial_beneficiaries,
        cast(prscrptn_drug_no_lis_benes as bigint)                   as part_d_no_lis_beneficiaries
    from source

),

final as (

    select
        case
            when not is_annual then cast(
                cast(year as varchar(4)) || '-'
                || lpad(cast(month_number as varchar(2)), 2, '0') || '-01'
                as date
            )
        end as report_date,
        *
    from renamed

)

select * from final
