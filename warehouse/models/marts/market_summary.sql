select market, segment, count(*) as customers, sum(order_count) as orders,
       sum(net_cents) as net_cents, sum(refunded_cents) as refunded_cents,
       sum(visits) as visits
from {{ ref('customer_360') }}
group by market, segment
