{{
    config(
        materialized='table',
        partition_by={
            'field': 'purchase_date',
            'data_type': 'date',
            'granularity': 'month'
        }
    )
}}

with enriched as (
    select * from {{ ref('int_orders_enriched') }}
)

select
    order_id,
    customer_id,
    customer_unique_id,
    customer_state,
    customer_city,
    order_status,
    order_purchase_timestamp,
    purchase_date,
    purchase_year,
    purchase_month,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    coalesce(item_count, 0)        as item_count,
    coalesce(total_price, 0)       as total_price,
    coalesce(total_freight, 0)     as total_freight,
    coalesce(order_total_value, 0) as order_total_value,
    delivery_days,
    is_late_delivery
from enriched
