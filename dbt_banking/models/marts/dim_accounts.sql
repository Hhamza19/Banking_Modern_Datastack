select
    account_id,
    customer_id,
    account_type,
    balance,
    currency,
    balance_range,
    balance_range_sort,
    created_at
from {{ ref('stg_accounts') }}
