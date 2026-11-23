with monthly as (
    select
        date_trunc('month', date_key)::date as month_start,
        sum(total_amount) as revenue
    from {{ ref('fact_sales') }}
    group by month_start
),

with_previous_month as (
    select
        month_start,
        revenue,
        case
            when date_diff('month', lag(month_start) over months, month_start) = 1
            then lag(revenue) over months
        end as previous_month_revenue
    from monthly
    window months as (order by month_start)
)

select
    strftime(month_start, '%Y-%m') as ym,
    revenue,
    previous_month_revenue,
    round(
        100.0 * (revenue - previous_month_revenue) / nullif(previous_month_revenue, 0),
        2
    ) as growth_pct
from with_previous_month
order by month_start
