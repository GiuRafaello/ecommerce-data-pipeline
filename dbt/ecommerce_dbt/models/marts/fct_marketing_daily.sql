with ads_daily as (

    select
        ad_date,
        sum(spend) as total_spend,
        sum(impressions) as total_impressions,
        sum(clicks) as total_clicks,
        sum(conversions) as total_conversions

    from {{ ref('stg_meta_ads_insights') }}
    group by ad_date

),

revenue_daily as (

    select
        order_day,
        sum(case when status = 'completed' then total_amount else 0 end) as revenue_completed

    from {{ ref('fct_orders') }}
    group by order_day

),

new_customers_paid_daily as (

    select
        signup_date,
        sum(new_customers) as new_paid_customers

    from {{ ref('int_customer_acquisition_daily') }}
    where acquisition_channel in ('paid_social', 'paid_search')
    group by signup_date

)

select
    a.ad_date,
    a.total_spend,
    a.total_impressions,
    a.total_clicks,
    a.total_conversions,
    coalesce(r.revenue_completed, 0) as revenue_completed,
    coalesce(n.new_paid_customers, 0) as new_paid_customers,

    case when a.total_spend > 0
        then round(coalesce(r.revenue_completed, 0) / a.total_spend, 2)
        else null
    end as roas,

    case when coalesce(n.new_paid_customers, 0) > 0
        then round(a.total_spend / n.new_paid_customers, 2)
        else null
    end as cac

from ads_daily a
left join revenue_daily r
    on a.ad_date = r.order_day
left join new_customers_paid_daily n
    on a.ad_date = n.signup_date
