with orders as (

    select * from {{ ref('int_orders_enriched') }}

),

exchange_rates as (

    select * from {{ ref('stg_bcb_usd_brl') }}

),

joined as (

    select
        o.*,
        er.usd_brl as usd_brl_rate,
        row_number() over (
            partition by o.order_id
            order by er.exchange_date desc
        ) as rn

    from orders o
    left join exchange_rates er
        on er.exchange_date <= o.order_day

)

select
    order_id,
    customer_id,
    product_id,
    product_name,
    category,
    quantity,
    unit_price,
    unit_cost,
    total_amount,
    gross_margin,
    status,
    order_date,
    order_day,
    customer_name,
    acquisition_channel,
    signup_date,
    usd_brl_rate,
    case when usd_brl_rate is not null
        then round(total_amount / usd_brl_rate, 2)
        else null
    end as total_amount_usd

from joined
where rn = 1
