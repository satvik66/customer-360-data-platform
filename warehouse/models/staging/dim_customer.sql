-- Intervals include the change date and exclude the following version's start.
select customer_id, market, tier, valid_from,
       lead(valid_from) over (partition by customer_id order by valid_from) as valid_to
from {{ source('silver','profiles') }}
