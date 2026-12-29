-- Aggregate each many-side independently to avoid multiplying revenue by visits.
with purchases as (
    select customer_id, count(*) as order_count, sum(net_cents) as net_cents,
           sum(refund_cents) as refunded_cents, max(ordered_on) as last_purchase
    from {{ ref('fct_orders') }} group by customer_id
), activity as (
    select customer_id, count(*) as visits, max(visited_on) as last_visit
    from {{ source('silver','visits') }} group by customer_id
), accounts as (
    select customer_id, count(*) as account_count
    from {{ source('silver','identities') }} group by customer_id
), combined as (
    select d.customer_id, d.market, d.tier, coalesce(a.account_count,0) as account_count,
           coalesce(v.visits,0) as visits, v.last_visit, p.last_purchase,
           coalesce(p.order_count,0) as order_count, coalesce(p.net_cents,0) as net_cents,
           coalesce(p.refunded_cents,0) as refunded_cents,
           {{ dbt.datediff("p.last_purchase", "cast('" ~ var('as_of','2025-12-31') ~ "' as date)", "day") }} as days_since_order
    from {{ ref('dim_customer') }} d
    left join purchases p on d.customer_id = p.customer_id
    left join activity v on d.customer_id = v.customer_id
    left join accounts a on d.customer_id = a.customer_id
    where d.valid_to is null
)
select *, case when order_count=0 then 'NO_ORDER'
               when days_since_order>90 then 'LAPSED'
               when net_cents>=250000 then 'HIGH_VALUE'
               when order_count>1 then 'REPEAT' else 'FIRST_ORDER' end as segment
from combined
