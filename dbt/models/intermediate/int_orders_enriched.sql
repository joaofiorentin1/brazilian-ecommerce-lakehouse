with orders as (
    select * from {{ ref('stg_orders') }}
),

customers as (
    select * from {{ ref('stg_customers') }}
),

order_items_agg as (
    select
        order_id,
        count(order_item_id)     as item_count,
        sum(price)               as total_price,
        sum(freight_value)       as total_freight,
        sum(total_item_value)    as order_total_value
    from {{ ref('stg_order_items') }}
    group by 1
),

enriched as (
    select
        o.order_id,
        o.customer_id,
        c.customer_unique_id,
        c.customer_state,
        c.customer_city,
        o.order_status,
        o.order_purchase_timestamp,
        o.purchase_date,
        o.purchase_year,
        o.purchase_month,
        o.order_delivered_customer_date,
        o.order_estimated_delivery_date,
        i.item_count,
        i.total_price,
        i.total_freight,
        i.order_total_value,
        datediff(o.order_delivered_customer_date, o.order_purchase_timestamp) as delivery_days,
        case
            when o.order_delivered_customer_date > o.order_estimated_delivery_date then true
            else false
        end as is_late_delivery
    from orders o
    left join customers c using (customer_id)
    left join order_items_agg i using (order_id)
)

select * from enriched
