with latest_events as (
    select *
    from {{ ref('raw_customers') }}
    qualify row_number() over (
        partition by customer_id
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
    customer_id,
    first_name,
    last_name,
    email,
    created_at
from latest_events
where not is_deleted
