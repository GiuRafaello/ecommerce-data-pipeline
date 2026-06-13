select
    product_id,
    product_name,
    category,
    price,
    cost,
    _loaded_at

from {{ source('ecommerce_raw', 'products') }}
