{% snapshot snap_customers %}

{{
    config(
        schema='snapshots',
        unique_key='customer_id',
        strategy='check',
        check_cols=['last_name', 'first_name', 'email'],
        hard_deletes='new_record'
    )
}}

select
    customer_id,
    first_name,
    last_name,
    email
from {{ ref('stg_customers') }}

{% endsnapshot %}
