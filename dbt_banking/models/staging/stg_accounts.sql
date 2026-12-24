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
    created_at
from latest_events
where not is_deleted
