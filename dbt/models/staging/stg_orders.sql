with source as (
    select * from {{ source('silver', 'orders') }}
),

renamed as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        date(order_purchase_timestamp)   as purchase_date,
        extract(year from order_purchase_timestamp)  as purchase_year,
        extract(month from order_purchase_timestamp) as purchase_month
    from source
    where order_id is not null
      and customer_id is not null
)

select * from renamed
