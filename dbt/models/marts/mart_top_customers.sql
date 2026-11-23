with customer_totals as (
    select
        c.customer_id,
        c.customer_name,
        c.region,
        count(*) as order_count,
        sum(f.total_amount) as total_spending
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
    group by c.customer_id, c.customer_name, c.region
)

select
    *,
    row_number() over (order by total_spending desc, customer_id) as spending_rank
from customer_totals
order by spending_rank
