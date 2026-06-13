select
    o.order_id,
    o.customer_id,
    o.product_id,
    o.quantity,
    o.unit_price,
    o.total_amount,
    o.status,
    o.order_date,
    o.order_day,
    p.product_name,
    p.category,
    p.cost as unit_cost,
    (o.unit_price - p.cost) * o.quantity as gross_margin,
    c.customer_name,
    c.acquisition_channel,
    c.signup_date

from {{ ref('stg_orders') }} o
left join {{ ref('stg_products') }} p
    on o.product_id = p.product_id
left join {{ ref('stg_customers') }} c
    on o.customer_id = c.customer_id
