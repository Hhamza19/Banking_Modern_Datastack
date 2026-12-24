with latest_events as (
    select *
    from {{ ref('raw_transactions') }}
    qualify row_number() over (
        partition by transaction_id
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
    transaction_id,
    account_id,
    txn_type,
    amount,
    related_account_id,
    status,
    created_at
from latest_events
where not is_deleted
