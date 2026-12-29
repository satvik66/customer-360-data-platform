select customer_id from {{ ref('customer_360') }}
where account_count < 1 or days_since_order < 0 or net_cents < 0
   or last_visit > cast('{{ var("as_of","2025-12-31") }}' as date)
union all
select customer_id from {{ ref('dim_customer') }}
where valid_from >= valid_to or valid_from > cast('{{ var("as_of","2025-12-31") }}' as date)
