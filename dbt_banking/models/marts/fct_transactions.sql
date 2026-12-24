{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='transaction_id',
        post_hook=[
            "delete from {{ this }} as target where not exists (select 1 from {{ ref('stg_transactions') }} as source where source.transaction_id = target.transaction_id)"
        ]
    )
}}

select
    transactions.transaction_id,
    transactions.account_id,
    accounts.customer_id,
    transactions.txn_type,
    transactions.amount,
    transactions.related_account_id,
    transactions.status,
    transactions.created_at
from {{ ref('stg_transactions') }} as transactions
left join {{ ref('dim_accounts') }} as accounts
    on transactions.account_id = accounts.account_id
