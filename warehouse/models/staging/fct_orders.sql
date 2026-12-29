select o.order_id, o.customer_id, o.account_id, o.ordered_on, d.market,
       d.tier as tier_at_purchase, o.gross_cents, o.refund_cents,
       o.gross_cents - o.refund_cents as net_cents
from {{ source('silver','orders') }} o
join {{ ref('dim_customer') }} d
  on o.customer_id = d.customer_id and o.ordered_on >= d.valid_from
 and (o.ordered_on < d.valid_to or d.valid_to is null)
