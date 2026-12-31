with latest_events as (
    select *
    from {{ ref('raw_accounts') }}
    qualify row_number() over (
        partition by account_id
        order by
            source_commit_lsn desc nulls last,
            source_change_lsn desc nulls last,
            source_event_serial_no desc nulls last,
            kafka_event_timestamp desc nulls last,
            source_partition desc,
            source_offset desc
    ) = 1
)
select
    account_id,
    customer_id,
    account_type,
    balance,
    currency,
        CASE
        WHEN balance IS NULL THEN NULL
        WHEN balance < 200 THEN '0 - 200'
        WHEN balance < 400 THEN '200 - 400'
        WHEN balance < 600 THEN '400 - 600'
        WHEN balance < 800 THEN '600 - 800'
        ELSE '800 - 1,000'
    END AS balance_range,
    CASE
        WHEN balance IS NULL THEN NULL
        WHEN balance < 200 THEN 1
        WHEN balance < 400 THEN 2
        WHEN balance < 600 THEN 3
        WHEN balance < 800 THEN 4
        ELSE 5
    END AS balance_range_sort,
    created_at
from latest_events
where not is_deleted
