select
    signup_date,
    acquisition_channel,
    count(distinct customer_id) as new_customers

from {{ ref('stg_customers') }}
group by signup_date, acquisition_channel
