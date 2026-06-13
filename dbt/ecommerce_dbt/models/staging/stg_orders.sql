with source as (

    select * from {{ source('ecommerce_raw', 'orders') }}

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by order_id
            order by _loaded_at desc
        ) as row_num

    from source

)

select
    order_id,
    customer_id,
    product_id,
    quantity,
    unit_price,
    total_amount,
    status,
    timestamp(order_date) as order_date,
    date(order_date) as order_day,
    _loaded_at

from deduplicated
where row_num = 1
