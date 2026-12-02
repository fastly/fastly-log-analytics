WITH fla_cv_archive AS (
    SELECT
        * {redact_replace},
        parseDateTime64BestEffortOrNull(timestamp, 3, 'UTC') AS event_timestamp
    FROM s3(
        {archive_url:String},
        {archive_access_key:String},
        {archive_secret_key:String},
        'Parquet',
        {archive_structure:String}
    )
    WHERE service_id = {tenant_service_id:String}
      AND domain = 'request'
      {archive_time_filter}
),
archive_logs AS (
    SELECT * FROM fla_cv_archive
)
