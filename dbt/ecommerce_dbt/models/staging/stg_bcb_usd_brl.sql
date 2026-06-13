with source as (

    select * from {{ source('ecommerce_raw', 'bcb_usd_brl') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by exchange_date
            order by _loaded_at desc
        ) as row_num

    from source

)

select
    exchange_date,
    usd_brl,
    _loaded_at

from deduplicated
where row_num = 1
