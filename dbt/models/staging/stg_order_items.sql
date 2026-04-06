with source as (
    select * from {{ source('silver', 'order_items') }}
),

renamed as (
    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        price + freight_value as total_item_value
    from source
    where order_id is not null
      and price > 0
      and freight_value >= 0
)

select * from renamed
