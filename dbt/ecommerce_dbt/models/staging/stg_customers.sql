select
    customer_id,
    name as customer_name,
    email,
    city,
    state,
    date(signup_date) as signup_date,
    acquisition_channel,
    _loaded_at

from {{ source('ecommerce_raw', 'customers') }}
