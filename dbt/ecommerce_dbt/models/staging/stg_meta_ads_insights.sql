with source as (

    select * from {{ source('ecommerce_raw', 'meta_ads_insights') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by campaign_id, date
            order by _loaded_at desc
        ) as row_num

    from source

)

select
    campaign_id,
    campaign_name,
    date(date) as ad_date,
    impressions,
    clicks,
    spend,
    conversions,
    _loaded_at

from deduplicated
where row_num = 1
