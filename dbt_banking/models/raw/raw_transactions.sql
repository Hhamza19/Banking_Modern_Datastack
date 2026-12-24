with raw_events as (
    select
        safe_cast(`partition` as int64) as source_partition,
        safe_cast(`offset` as int64) as source_offset,
        timestamp_millis(safe_cast(kafka_timestamp_ms as int64)) as kafka_event_timestamp,
        operation,
        json_value(source_json, '$.commit_lsn') as source_commit_lsn,
        json_value(source_json, '$.change_lsn') as source_change_lsn,
        safe_cast(json_value(source_json, '$.event_serial_no') as int64) as source_event_serial_no,
        coalesce(cast(after_json as string), cast(before_json as string)) as row_image_json
    from {{ source('banking_raw', 'transactions') }}
),
typed_events as (
    select
        source_partition,
        source_offset,
        kafka_event_timestamp,
        operation,
        coalesce(operation = 'd', false) as is_deleted,
        source_commit_lsn,
        source_change_lsn,
        source_event_serial_no,
        safe_cast(json_value(row_image_json, '$.id') as int64) as transaction_id,
        safe_cast(json_value(row_image_json, '$.account_id') as int64) as account_id,
        json_value(row_image_json, '$.txn_type') as txn_type,
        safe_cast(json_value(row_image_json, '$.amount') as numeric) as amount,
        safe_cast(json_value(row_image_json, '$.related_account_id') as int64) as related_account_id,
        json_value(row_image_json, '$.status') as status,
        safe_cast(
            regexp_replace(
                json_value(row_image_json, '$.created_at'),
                r'(\.[0-9]{6})[0-9]+(Z|[+-][0-9]{2}:[0-9]{2})$',
                r'\1\2'
            ) as timestamp
        ) as created_at
    from raw_events
)
select *
from typed_events
