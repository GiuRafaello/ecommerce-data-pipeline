select
    customer_id,
    customer_name,
    email,
    city,
    state,
    signup_date,
    acquisition_channel

from {{ ref('stg_customers') }}
