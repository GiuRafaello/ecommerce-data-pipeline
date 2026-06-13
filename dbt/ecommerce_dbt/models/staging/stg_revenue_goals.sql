select
    category,
    ` month ` as goal_month,
    revenue_goal,
    _loaded_at

from {{ source('ecommerce_raw', 'sheets_revenue_goals') }}
