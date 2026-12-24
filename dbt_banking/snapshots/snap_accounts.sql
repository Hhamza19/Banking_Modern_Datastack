{% snapshot snap_accounts %}

{{
    config(
        schema='snapshots',
        unique_key='account_id',
        strategy='check',
        check_cols=['customer_id', 'account_type', 'balance'],
        hard_deletes='new_record'
    )
}}

select
    account_id,
    customer_id,
    account_type,
    balance
from {{ ref('stg_accounts') }}

{% endsnapshot %}
