WITH fla_cv_archive AS (
    SELECT
        * EXCEPT (_archive_precise_timestamp) {redact_replace},
        _archive_precise_timestamp AS event_timestamp
    FROM (
        SELECT *, {archive_timestamp} AS _archive_precise_timestamp
        FROM s3(
            {archive_url:String},
            {archive_access_key:String},
            {archive_secret_key:String},
            'Parquet',
            {archive_structure:String}
        )
        WHERE service_id = {tenant_service_id:String}
          AND domain = 'request'
    )
    WHERE 1 {archive_time_filter}
),
archive_logs AS (
    SELECT * FROM fla_cv_archive
)
