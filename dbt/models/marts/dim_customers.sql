{{
    config(materialized='table')
}}

with customers as (
    select * from {{ ref('stg_customers') }}
),

customer_orders as (
    select
        customer_unique_id,
        count(distinct order_id)        as total_orders,
        sum(order_total_value)          as lifetime_value,
        min(order_purchase_timestamp)   as first_order_date,
        max(order_purchase_timestamp)   as last_order_date
    from {{ ref('int_orders_enriched') }}
    where order_status = 'delivered'
    group by 1
),

final as (
    select
        c.customer_unique_id,
        c.customer_city,
        c.customer_state,
        c.customer_zip_code_prefix,
        coalesce(o.total_orders, 0)     as total_orders,
        coalesce(o.lifetime_value, 0)   as lifetime_value,
        o.first_order_date,
        o.last_order_date,
        case
            when o.total_orders >= 3 then 'loyal'
            when o.total_orders = 2 then 'returning'
            when o.total_orders = 1 then 'new'
            else 'inactive'
        end as customer_segment
    from customers c
    left join customer_orders o using (customer_unique_id)
)

select * from final
