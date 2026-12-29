with expected as (
 select count(*) as n, sum(gross_cents-refund_cents) as net, sum(refund_cents) as refunds
 from {{ source('silver','orders') }}
), actual as (
 select sum(orders) as n, sum(net_cents) as net, sum(refunded_cents) as refunds,
        sum(customers) as customers, sum(visits) as visits
 from {{ ref('market_summary') }}
)
select a.* from actual a cross join expected e
where e.n <> a.n or e.net <> a.net or e.refunds <> a.refunds
   or a.customers <> (select count(distinct customer_id) from {{ source('silver','profiles') }})
   or a.visits <> (select count(*) from {{ source('silver','visits') }})
   or a.n is null or e.n=0
