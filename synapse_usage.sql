
-- Synapse data warehouse analysis queries
-- Co-authored with CoCo
// ABSTRACT & INTRODUCTION
// Date anchor points
SET DATE_ANCHOR = DATE('2025-08-07');
SET YEAR_ANCHOR = YEAR($DATE_ANCHOR);

// 2. A platform at scale
// Total petabytes uploaded to synapse that live within our servers before DATE_ANCHOR
with filtered_files as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        MAX(CONTENT_SIZE) as CONTENT_SIZE,
        count(*) as number_of_files
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    WHERE
        -- NOT STORED ON OUR SERVERS
        BUCKET IS NOT NULL
        -- AND
        --  -- NOT A DELETED FILE
        -- CHANGE_TYPE != 'DELETE'
        AND
        -- NOT MARKED FOR GARBAGE COLLECTION
        STATUS != 'ARCHIVED' AND NOT IS_PREVIEW AND
        -- UPLOADED BEFORE DATE_ANCHOR
        CREATED_ON <= $DATE_ANCHOR
    GROUP BY
        S3_URL, CONTENT_MD5
    ORDER BY
        number_of_files DESC
)
select
    SUM(CONTENT_SIZE) / power(10, 15) AS size_in_pb
from
    filtered_files;

// petabytes uploaded over time (Figure 1)
WITH file_details AS (
    SELECT
        CONCAT(BUCKET, '/', KEY) AS s3_url,
        CONTENT_MD5,
        MAX(CONTENT_SIZE) AS content_size,
        min(DATE_TRUNC('YEAR', CREATED_ON)) as first_upload_year
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    WHERE
        BUCKET IS NOT NULL
        AND STATUS != 'ARCHIVED'
        AND NOT IS_PREVIEW
        AND CREATED_ON <= $DATE_ANCHOR
    GROUP BY
        s3_url, CONTENT_MD5
)
SELECT
    first_upload_year,
    SUM(content_size) / power(10, 15) AS pb_uploaded_this_year,
    SUM(SUM(content_size) / power(10, 15) ) OVER (ORDER BY first_upload_year) AS cumulative_pb_uploaded
FROM
    file_details
GROUP BY
    first_upload_year
ORDER BY
    first_upload_year;

// Total users created by date anchor
select
    count(distinct id) as number_of_users
from
    synapse_data_warehouse.synapse_raw.userprofilesnapshot
where
    YEAR(created_on) <= $YEAR_ANCHOR;

// Number of synapse accounts created per year 2012-2025
WITH dedup_users AS (
    SELECT
        DISTINCT id, created_on
    FROM
        synapse_data_warehouse.synapse_raw.userprofilesnapshot
    WHERE
        YEAR(created_on) <= $YEAR_ANCHOR
)
select
    YEAR(created_on) as created_on_yr,
    count(*) as number_of_users_created_accounts
from
    dedup_users
where
    created_on is not null and
    YEAR(created_on) <= $YEAR_ANCHOR
group by
    YEAR(created_on)
order by
    YEAR(created_on);

// In 2025, among the registered Synapse users, there were 23,982 users that downloaded at least one file on Synapse
WITH users_with_activity (user_id) AS (
    select
        user_id
    from
        synapse_data_warehouse.synapse_event.objectdownload_event
    WHERE
        YEAR(record_date) = $YEAR_ANCHOR
    UNION
    select
        user_id
    from
        synapse_data_warehouse.synapse_event.fileupload_event
    WHERE
        YEAR(record_date) = $YEAR_ANCHOR
)
SELECT
    COUNT(DISTINCT USER_ID) AS USERS_WITH_ACTIVITY
FROM
    users_with_activity;

// In YEAR_ANCHOR, how many download events were there across how many Synapse files,
// What was the average file download events per day
// Only include file entity downloads
select
    count(*) as number_of_downloads,
    count(distinct association_object_id) as number_of_file_entities,
    count(distinct user_id) as number_of_unique_users,
    sum(file_latest.content_size) / power(10, 15) as size_in_pb,
    number_of_downloads/365 as avg_downloads_per_day
from
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    objectdownload_event.file_handle_id = file_latest.id
where
    YEAR(record_date)= $YEAR_ANCHOR and
    association_object_id is not null and
    association_object_type = 'FileEntity' and
    project_id IS NOT NULL;

// finding that "programmatic (API) access is the dominant mode of use" lacks its supporting percentage in every draft (see Section 4).
SELECT
    access_event.client,
    count(*) as number_of_downloads
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
JOIN
    synapse_data_warehouse.synapse_event.access_event ON
    objectdownload_event.session_id = access_event.session_id
WHERE
    YEAR(objectdownload_event.record_date) = $YEAR_ANCHOR and
    YEAR(access_event.record_date) = $YEAR_ANCHOR and
    objectdownload_event.association_object_id is not null and
    objectdownload_event.association_object_type = 'FileEntity' and
    objectdownload_event.project_id IS NOT NULL and
    access_event.client not in ('UNKNOWN', 'JAVA')
GROUP BY
    access_event.client;

// 3. Governance as the operationalization of TRUST and CARE
// 3.1 A spectrum, not a switch
// number of is_restricted / is_controlled / is_public combinations before DATE_ANCHOR
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on <= $DATE_ANCHOR and
        snapshot_date >= $DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), all_non_deleted_nodes_before_date as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
)
select
    COUNT(*) AS total_files,
    COUNT(DISTINCT id) as num_entities,
    SUM(CASE WHEN is_public THEN 1 ELSE 0 END) AS num_public_files,
    SUM(CASE WHEN is_public and is_controlled and not is_restricted THEN 1 ELSE 0 END) AS num_public_and_only_controlled,
    SUM(CASE WHEN is_public and is_restricted and not is_controlled THEN 1 ELSE 0 END) AS num_public_and_only_clickwrap,
    SUM(CASE WHEN is_public and (is_controlled or is_restricted) THEN 1 ELSE 0 END) AS num_public_and_controlled_or_clickwrap,
    SUM(CASE WHEN is_public and is_restricted and is_controlled THEN 1 ELSE 0 END) AS num_public_and_controlled_and_clickwrap,
    SUM(CASE WHEN is_public and is_controlled THEN 1 ELSE 0 END) AS num_public_and_controlled,
    SUM(CASE WHEN is_public and is_restricted THEN 1 ELSE 0 END) AS num_public_and_clickwrap,
from
    all_non_deleted_nodes_before_date;

// adding percentages
WITH node_latest_before_date_anchor AS (
    SELECT *
    FROM synapse_data_warehouse.synapse_event.node_event
    WHERE modified_on <= $DATE_ANCHOR
      AND snapshot_date >= $DATE_ANCHOR - INTERVAL '30 days'
      AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
all_non_deleted_nodes_before_date AS (
    SELECT *
    FROM node_latest_before_date_anchor
    WHERE NOT (
        change_type = 'DELETE'
        OR benefactor_id = '1681355'
        OR parent_id = '1681355'
    )
),
counts AS (
    SELECT
        COUNT(*) AS total_files,
        SUM(CASE WHEN is_public THEN 1 ELSE 0 END) AS num_public_files,
        SUM(CASE WHEN is_public AND is_controlled AND NOT is_restricted
                 THEN 1 ELSE 0 END) AS num_public_and_only_controlled,
        SUM(CASE WHEN is_public AND is_restricted AND is_controlled
                 THEN 1 ELSE 0 END) AS num_public_and_controlled_and_clickwrap,
        SUM(CASE WHEN is_public AND is_controlled
                 THEN 1 ELSE 0 END) AS num_public_and_controlled,
    FROM all_non_deleted_nodes_before_date
)
SELECT
    counts.*,
    ROUND(100.0 * num_public_and_controlled
        / NULLIF(num_public_files, 0), 1) AS pct_num_public_and_controlled,
    ROUND(100.0 * num_public_and_controlled_and_clickwrap
        / NULLIF(num_public_and_controlled, 0), 1) AS pct_public_or_controlled_clickwrap,
    ROUND(100.0 * num_public_and_only_controlled
        / NULLIF(num_public_and_controlled, 0), 1)
        AS pct_public_or_controlled_controlled
FROM counts;

// Number of open data nodes 
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on <= $DATE_ANCHOR and
        snapshot_date >= $DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), all_non_deleted_nodes_before_date as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
)
SELECT
    all_non_deleted_nodes_before_date.NODE_TYPE,
    count(*)
FROM
    synapse_rds_snapshot.prod_595.data_type
JOIN
    all_non_deleted_nodes_before_date ON
    data_type.OBJECT_ID = all_non_deleted_nodes_before_date.id
WHERE
    data_type.DATA_TYPE = 'OPEN_DATA'
GROUP BY
    all_non_deleted_nodes_before_date.NODE_TYPE;

// 3.2 The measurable friction of doing this right
// Confirm access rquirement names
select
    distinct id, name
from
    synapse_data_warehouse.synapse.accessrequirement_latest
where
    id in (
        9603055,
        9605913,
        9606644,
        9606593,
        9606557,
        9606541,
        9606508,
        9605435,
        9605422,
        9605255,
        9605240,
        9606270,
        9606268,
        9606115,
        9605543,
        9605351,
        -- 9606506, --only staging EL-LLFS
        -- 9606091, --archived ELITE
        9605444,
        9605700
    );

// count of distinct requests submitted before anchor
-- SELECT COUNT(DISTINCT data_access_request_id) AS requests
-- FROM sage.governance.data_access_submission_dashboard
-- WHERE access_requirement_id IN (
--     9603055, 9605913, 9606644, 9606593, 9606557, 9606541, 9606508, 9605435, 9605422,
--     9605255, 9605240, 9606270, 9606268, 9606115, 9605543, 9605351,
--     9605444, 9605700)
--   AND submitted_on < DATEADD(day, 1, $DATE_ANCHOR::DATE);

-- // State of each data access request at the date anchor, based on its last reviewed submission
-- WITH s AS (
--     SELECT data_access_request_id, data_access_submission_id, reviewed_on, submission_status
--     FROM sage.governance.data_access_submission_dashboard
--     WHERE access_requirement_id IN (
--         9603055, 9605913, 9606644, 9606593, 9606557, 9606541, 9606508, 9605435, 9605422,
--         9605255, 9605240, 9606270, 9606268, 9606115, 9605543, 9605351,
--         9605444, 9605700)
--       -- only submissions with a review decision made on or before the anchor
--     --   AND submission_status IN ('Approved', 'Rejected')
--       AND reviewed_on < DATEADD(day, 1, $DATE_ANCHOR::DATE)
--     -- most recently reviewed submission per request
--     QUALIFY ROW_NUMBER() OVER (PARTITION BY data_access_request_id
--                                ORDER BY reviewed_on DESC, data_access_submission_id DESC) = 1
-- )
-- SELECT COALESCE(submission_status, 'Total') AS state,
--        COUNT(*) AS requests,
--        ROUND(100 * requests / SUM(requests) OVER (PARTITION BY GROUPING(submission_status)), 1) AS pct
-- FROM s
-- GROUP BY GROUPING SETS ((submission_status), ())
-- ORDER BY requests DESC;

-- WITH requests AS (
--     SELECT
--         data_access_request_id,
--         MAX(IFF(attempt = 1 AND submission_status = 'Rejected', 1, 0))
--             AS initially_rejected,
--         MAX(IFF(attempt > 1 AND submission_status = 'Approved', 1, 0))
--             AS subsequently_approved
--     FROM sage.governance.data_access_submission_dashboard
--     WHERE access_requirement_id IN (
--         9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
--         9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
--         9606268, 9606115, 9605543, 9605351, 9605444, 9605700
--     )
--       AND reviewed_on < DATEADD(day, 1, $DATE_ANCHOR::DATE)
--     GROUP BY data_access_request_id
-- )
-- SELECT
--     COUNT(*) AS initially_rejected_requests,
--     SUM(subsequently_approved) AS eventually_approved,
--     COUNT(*) - SUM(subsequently_approved) AS never_approved,
--     ROUND(100 * SUM(subsequently_approved) / COUNT(*), 1)
--         AS pct_eventually_approved
-- FROM requests
-- WHERE initially_rejected = 1;


// Get count of data access submissions reviewed prior to the date anchor
WITH t AS (
  SELECT SUM(received_count)  AS received,
         SUM(approved_count)  AS approved,
         SUM(rejected_count)  AS rejected,
         SUM(cancelled_count) AS cancelled
  FROM synapse_data_warehouse.synapse_aggregate.DATA_ACCESS_SUBMISSION_AGGREGATE
  WHERE agg_period = 'DAILY'
    AND agg_period_start <= $DATE_ANCHOR
    AND agg_access_requirement_id IN (
        9603055, 9605913, 9606644, 9606593, 9606557, 9606541, 9606508, 9605435, 9605422,
        9605255, 9605240, 9606270, 9606268, 9606115, 9605543, 9605351,
        9605444, 9605700)
)
SELECT received, approved, rejected, cancelled,
       received - approved - rejected - cancelled AS pending,
       ROUND(100 * approved  / NULLIF(received, 0), 1) AS pct_approved,
       ROUND(100 * rejected  / NULLIF(received, 0), 1) AS pct_rejected,
       ROUND(100 * cancelled / NULLIF(received, 0), 1) AS pct_cancelled,
       ROUND(100 * (received - approved - rejected - cancelled) / NULLIF(received, 0), 1) AS pct_pending
FROM t;

// Get submission cycle counts
WITH submissions AS (
    SELECT
        data_access_request_id,
        data_access_submission_id,
        attempt,
        submission_status,
        reviewed_on,
        submitted_on
    FROM sage.governance.data_access_submission_dashboard
    WHERE access_requirement_id IN (
        9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
        9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
        9606268, 9606115, 9605543, 9605351, 9605444, 9605700
    )
),
cancelled AS (
    SELECT COUNT(*) AS cancelled_submissions
    FROM submissions
    WHERE submission_status = 'Cancelled' and submitted_on < DATEADD(day, 1, $DATE_ANCHOR::DATE)
),
reviewed_submissions AS (
    SELECT
        *,
        SUM(IFF(attempt = 1, 1, 0)) OVER (
            PARTITION BY data_access_request_id
            ORDER BY reviewed_on, data_access_submission_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS submission_cycle
    FROM submissions
    WHERE submission_status IN ('Approved', 'Rejected')
      AND reviewed_on < DATEADD(day, 1, $DATE_ANCHOR::DATE)
),
request_cycles AS (
    SELECT
        data_access_request_id,
        submission_cycle,
        FIRST_VALUE(submission_status) OVER (
            PARTITION BY data_access_request_id, submission_cycle
            ORDER BY reviewed_on, data_access_submission_id
        ) AS initial_status,
        submission_status AS final_status,
        attempt AS final_attempt
    FROM reviewed_submissions
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY data_access_request_id, submission_cycle
        ORDER BY reviewed_on DESC, data_access_submission_id DESC
    ) = 1
)
SELECT
    COUNT(*) AS total_cycles,
    (SELECT cancelled_submissions FROM cancelled) AS cancelled_submissions,
    COUNT_IF(final_status = 'Approved') AS approved_cycles,
    COUNT_IF(final_status = 'Rejected') AS rejected_cycles,
    COUNT_IF(initial_status = 'Approved') AS initially_approved,
    COUNT_IF(initial_status = 'Rejected') AS initially_rejected,
    COUNT_IF(
        initial_status = 'Rejected'
        AND final_status = 'Approved'
    ) AS rejected_then_approved,
    COUNT_IF(
        initial_status = 'Rejected'
        AND final_status = 'Rejected'
    ) AS remained_rejected,
    ROUND(
        100 * rejected_then_approved / NULLIF(initially_rejected, 0), 1
    ) AS pct_rejected_then_approved
FROM request_cycles;

// Extract rejection rate status
// The results of this was handed off to do LLM analysis of rejection reasons
SELECT
    data_access_submission_dashboard.data_access_submission_id,
    data_access_submission_dashboard.submission_status_reason,
    data_access_submission_dashboard.submission_status,
    TO_VARCHAR(research_project.idu, 'UTF-8') as IDU
FROM
    sage.governance.data_access_submission_dashboard
LEFT JOIN
    synapse_data_warehouse.rds_raw.research_project ON
    data_access_submission_dashboard.research_project_id = research_project.id
WHERE
    data_access_submission_dashboard.reviewed_on <= $DATE_ANCHOR AND
    data_access_submission_dashboard.submission_status = 'Rejected' AND
    data_access_submission_dashboard.access_requirement_id in (
        9603055,
        9605913,
        9606644,
        9606593,
        9606557,
        9606541,
        9606508,
        9605435,
        9605422,
        9605255,
        9605240,
        9606270,
        9606268,
        9606115,
        9605543,
        9605351,
        9605444,
        9605700
    );


// Annual rewnewals and updates + users
-- WITH changes AS (                  -- one row per person per approved change
--     SELECT c.data_access_submission_id,
--            c.accessor_id,
--            c.accessor_change_type,
--            c.access_requirement_id,
--            c.access_requirement_version,
--            c.change_established_on,
--            c.access_expires_on,
--            s.created_by,                       -- the requester
--            s.submission_type
--     FROM synapse_data_warehouse.synapse_event.ACCESSOR_CHANGE_EVENT c
--     JOIN synapse_data_warehouse.synapse_event.DATA_ACCESS_SUBMISSION_EVENT s
--       USING (data_access_submission_id)
--     WHERE s.submission_type IN ('Annual Renewal', 'Update')
--       AND c.change_established_on < DATEADD(day, 1, $DATE_ANCHOR::DATE) -- when the submission was approved
-- ),
-- per_request AS (
--     SELECT data_access_submission_id, created_by, COUNT(DISTINCT accessor_id) AS n_people
--     FROM changes GROUP BY 1, 2
-- ),
-- per_requester AS (
--     SELECT created_by, MAX(n_people) AS max_people
--     FROM per_request GROUP BY 1
-- )
-- SELECT
--     (SELECT COUNT(*) FROM per_request)                  AS approved_requests,
--     (SELECT COUNT(*) FROM per_requester)                AS requesters,
--     COUNT(DISTINCT accessor_id)                         AS people_covered,
--     COUNT(DISTINCT IFF(accessor_change_type = 'RENEW_ACCESS', accessor_id, NULL)) AS people_renewed,
-- FROM changes;

-- WITH changes AS (                  -- one row per person per approved change
--     SELECT c.data_access_submission_id,
--            c.accessor_id,
--            c.accessor_change_type,
--            c.access_requirement_id,
--            c.access_requirement_version,
--            c.change_established_on,
--            c.access_expires_on,
--            s.created_by,                       -- the requester
--            s.submission_type
--     FROM synapse_data_warehouse.synapse_event.ACCESSOR_CHANGE_EVENT c
--     JOIN synapse_data_warehouse.synapse_event.DATA_ACCESS_SUBMISSION_EVENT s
--       USING (data_access_submission_id)
--     WHERE s.submission_type IN ('Annual Renewal', 'Update')
--       AND c.change_established_on < DATEADD(day, 1, $DATE_ANCHOR::DATE) -- when the submission was approved
--       AND c.access_requirement_id IN (
--         9603055, 9605913, 9606644, 9606593, 9606557, 9606541, 9606508,
--         9605435, 9605422, 9605255, 9605240, 9606270, 9606268, 9606115,
--         9605543, 9605351, 9606506, 9606091, 9605444, 9605700,
--     )
-- ), per_request AS (
--     SELECT data_access_submission_id, created_by, COUNT(DISTINCT accessor_id) AS n_people
--     FROM changes GROUP BY 1, 2
-- ),
-- per_requester AS (
--     SELECT created_by, MAX(n_people) AS max_people
--     FROM per_request GROUP BY 1
-- )
-- SELECT
--     (SELECT COUNT(*) FROM per_request)                  AS approved_requests,
--     (SELECT COUNT(*) FROM per_requester)                AS requesters,
--     COUNT(DISTINCT accessor_id)                         AS people_covered,
--     COUNT(DISTINCT IFF(accessor_change_type = 'RENEW_ACCESS', accessor_id, NULL)) AS people_renewed,
-- FROM changes;

-- // was someone eventually approved
-- with s as (
--     select *,
--            -- state of the submission at the cutoff: reviewed after the cutoff = still pending
--            iff(submission_status in ('Approved', 'Rejected')
--                and (reviewed_on is null or reviewed_on >= dateadd(day, 1, $DATE_ANCHOR::date)),
--                'Pending at cutoff', submission_status) as status_at_cutoff
--     from sage.governance.data_access_submission_dashboard
--     where access_requirement_id in (
--         9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
--         9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
--         9606268, 9606115, 9605543, 9605351, 9605444, 9605700
--     )
--       and submitted_on < dateadd(day, 1, $DATE_ANCHOR::date)
-- ),
-- -- one row per submission: earliest approval (by the cutoff) of this or any later submission in the same request
-- d as (
--     select
--         s.data_access_submission_id,
--         any_value(s.status_at_cutoff) as status,
--         any_value(s.submitted_on) as sub_on,
--         min(iff(l.submission_status = 'Approved'
--                 and l.reviewed_on < dateadd(day, 1, $DATE_ANCHOR::date),
--                 l.reviewed_on, null)) as appr_on
--     from s
--     left join s l
--         on l.data_access_request_id = s.data_access_request_id
--         and l.submitted_on >= s.submitted_on
--     group by s.data_access_submission_id
-- )
-- select
--     coalesce(status, 'all') as cohort,
--     count(*) as submissions,
--     round(submissions / sum(submissions) over (partition by grouping(status)) * 100, 1) as pct_of_all,
--     count(appr_on) as eventually_approved,
--     round(eventually_approved / submissions * 100, 1) as pct_eventually_approved
-- from d
-- group by grouping sets ((status), ())
-- order by submissions desc;


// 4. FAIR in practice… and its hidden labor
// 4.2 The metadata gap, and why it matters most
SET PORTAL_DATE_ANCHOR = DATE('2026-06-01');
// Metadata percentage
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc

    ) = 1
), all_non_deleted_nodes_before_date as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
)
select
    sum(CASE
        WHEN annotations:annotations != {} AND is_public
        THEN 1
        ELSE 0
    END) / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0) AS percent_annotated,
    count_if(is_public) as public_count
from
    all_non_deleted_nodes_before_date;


// Table 4: storage volume before date anchor
// ADTR

// Data volume
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        project_id = 2580853 and
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    RIGHT JOIN
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 12), 2) as size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_tb
from
    file_stats;

// unique data downloaders 1/1/2022 - date_anchor
select
    count(distinct user_id),
    ROUND(sum(file_latest.content_size) / power(10, 15), 2) as size_in_pb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR and
    project_id = 2580853;

// percent annotated and public entity count
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        project_id = 2580853 and
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// NF-OSI
// data volume
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 52677631 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), nf_projects as (
    select
        cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
), node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    join
        nf_projects
        on node_latest_before_date_anchor.project_id = nf_projects.project_id
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    join
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 12), 2) as size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_tb
from
    file_stats;

// NF-OSI percent annotated and public count
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 52677631 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), nf_projects as (
    select
        cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
), node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    join
        nf_projects
        on node_latest_before_date_anchor.project_id = nf_projects.project_id
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// unique data downloaders 1/1/2022 - date_anchor
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 52677631 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), nf_projects as (
    select
        cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
)
select
    count(distinct user_id),
    ROUND(sum(file_latest.content_size) / power(10, 12), 2) as size_in_pb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
join
    nf_projects on
    nf_projects.project_id = objectdownload_event.project_id
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    -- association_object_type is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR;

// CCKP
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 69808225 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), projects as (
    select
        distinct cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
), node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    join
        projects
        on node_latest_before_date_anchor.project_id = projects.project_id
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    join
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 12), 2) as size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_tb
from
    file_stats;

// CCKP percent annotated and public count
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 69808225 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), projects as (
    select
        distinct cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
), node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    join
        projects
        on node_latest_before_date_anchor.project_id = projects.project_id
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// unique data downloaders 1/1/2022 - date_anchor
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 69808225 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
    -- The view was created on 09/12/2025, but the projects within this project view were created before 2025
), projects as (
    select
        distinct cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
)
select
    count(distinct user_id),
    ROUND(sum(file_latest.content_size) / power(10, 12), 2) as size_in_tb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
join
    projects on
    projects.project_id = objectdownload_event.project_id
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    -- association_object_type is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR;

// dHealth
// data volume
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 21994970 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), projects as (
    select
        cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
), node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    join
        projects
        on node_latest_before_date_anchor.project_id = projects.project_id
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    join
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 9), 2) as size_in_gb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 9), 2) AS public_size_gb
from
    file_stats;

// dHealth percent annotated and public count
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 21994970 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), projects as (
    select
        cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
), node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    join
        projects
        on node_latest_before_date_anchor.project_id = projects.project_id
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// unique data downloaders 1/1/2022 - date_anchor
with get_view_in_time as (
    // Get the view of the project as of a certain date.
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        id = 21994970 and
        modified_on < $PORTAL_DATE_ANCHOR
    order by modified_on desc LIMIT 1
), projects as (
    select
        cast(scopes.value as integer) as project_id
    from
        get_view_in_time,
        lateral flatten(input => get_view_in_time.scope_ids) scopes
)
select
    count(distinct user_id),
    ROUND(sum(file_latest.content_size) / power(10, 12), 2) as size_in_tb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
join
    projects on
    projects.project_id = objectdownload_event.project_id
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    -- association_object_type is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR;

// ARK
// data volume
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            26710600
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    join
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 12), 2) as size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_tb
from
    file_stats;

// ARK percent annotated and public count
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            26710600
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// unique data downloaders 1/1/2022 - date_anchor
select
    count(distinct user_id) as number_of_unique_users,
    count(*) as number_of_downloads,
    ROUND(sum(file_latest.content_size) / power(10, 12), 2) as size_in_tb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR and
    project_id in (
        26710600
    );

// Project GENIE
// data volume
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            7222066,
            27056172
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    join
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 9), 2) as size_in_gb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 9), 2) AS public_size_gb
from
    file_stats;

// Project GENIE percent annotated and public count
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            7222066,
            27056172
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// unique data downloaders 1/1/2022 - date_anchor
select
    count(distinct user_id) as number_of_unique_users,
    count(*) as number_of_downloads,
    ROUND(sum(file_latest.content_size) / power(10, 12), 2) as size_in_tb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR and
    project_id in (
        7222066,
        27056172
    );

// ELITE
// data volume
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            27229419,
            52072575,
            52072939,
            52237024,
            52642213,
            53124793
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    join
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 12), 2) as size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_tb
from
    file_stats;

// ELITE percent annotated and public count
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            27229419,
            52072575,
            52072939,
            52237024,
            52642213,
            53124793
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// unique data downloaders 1/1/2022 - date_anchor
select
    count(distinct user_id) as number_of_unique_users,
    count(*) as number_of_downloads,
    ROUND(sum(file_latest.content_size) / power(10, 12), 2) as size_in_tb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR and
    project_id in (
        27229419,
        52072575,
        52072939,
        52237024,
        52642213,
        53124793
    );

// ALS knowledge portal
// data volume
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id, file_handle_id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            64892175
        )
), file_stats as (
    SELECT
        CONCAT(BUCKET, '/', KEY) as S3_URL,
        CONTENT_MD5,
        project_latest.is_public,
        max(file_latest.content_size) AS MAX_FILE_SIZE,
    FROM
        SYNAPSE_DATA_WAREHOUSE.SYNAPSE.FILE_LATEST
    join
        project_latest
        on file_latest.id = project_latest.file_handle_id
    GROUP BY
        S3_URL, CONTENT_MD5, project_latest.is_public
)
select
    ROUND(sum(max_file_size) / power(10, 12), 2) as size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_tb
from
    file_stats;

// ALS knowledge portal percent annotated and public count
with node_latest_before_date_anchor as (
    select
        *
    from
        synapse_data_warehouse.synapse_event.node_event
    where
        modified_on < $PORTAL_DATE_ANCHOR and
        snapshot_date >= $PORTAL_DATE_ANCHOR - interval '30 days' and
        node_type = 'file'
    qualify row_number() over (
        partition by id
        order by change_timestamp desc, snapshot_timestamp desc
    ) = 1
), project_latest as (
    select
        *
    from
        node_latest_before_date_anchor
    WHERE
        NOT (
            CHANGE_TYPE = 'DELETE' OR
            BENEFACTOR_ID = '1681355' OR
            PARENT_ID = '1681355'
        ) and
        project_id in (
            64892175
        )
)
select
    ROUND((100.0 * SUM(
        CASE
            WHEN project_latest.annotations:annotations != {} AND is_public
            THEN 1
            ELSE 0
        END
    )
    / NULLIF(SUM(CASE WHEN is_public THEN 1 ELSE 0 END), 0)
    ), 2) as percent_annotated,
    count_if(is_public) as public_count
FROM
    project_latest;

// unique data downloaders 1/1/2022 - date_anchor
select
    count(distinct user_id) as number_of_unique_users,
    count(*) as number_of_downloads,
    ROUND(sum(file_latest.content_size) / power(10, 12), 2) as size_in_tb,
    min(record_date),
    max(record_date)
from
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest ON
    file_latest.id = objectdownload_event.file_handle_id
where
    association_object_id is not null and
    association_object_type = 'FileEntity' and
    record_date < $PORTAL_DATE_ANCHOR and
    project_id in (
        64892175
    );

// 4.3 Economics of reuse
// UKB data users and volume Nov 1, 2023 - Nov 30, 2023

SELECT
    count(distinct user_id) as unique_users,
    SUM(file_latest.content_size) / POWER(10, 12) AS size_in_tb,

    -- Lower-bound estimate: $0.05 / GiB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.05 AS lower_bound_egress_cost_usd,

    -- Upper-bound estimate: $0.09 / GiB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.09 AS upper_bound_egress_cost_usd

FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    project_id = 51364943
    AND record_date BETWEEN DATE('2023-10-01') AND DATE('2023-11-30');

// UKB data users and volume 2024

select
    count(distinct user_id) as unique_users,
    sum(file_latest.content_size) / power(10, 12) as size_in_tb,
    -- Lower-bound estimate: $0.05 / GB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.05 AS lower_bound_egress_cost_usd,

    -- Upper-bound estimate: $0.09 / GB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.09 AS upper_bound_egress_cost_usd
from
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    on objectdownload_event.file_handle_id = file_latest.id
where
    project_id = 51364943 and
    record_date BETWEEN DATE('2024-01-01') AND DATE('2024-12-31');

// data access submission volume 2025 vs 2026
with s as (
    select submitted_on
    from sage.governance.data_access_submission_dashboard
    where access_requirement_id in (
        9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
        9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
        9606268, 9606115, 9605543, 9605351, 9605444, 9605700
    )
),
w as (
    select 'Calendar year (2026 partial)' as comparison,
           count_if(year(submitted_on) = 2025) as y2025,
           count_if(year(submitted_on) = 2026) as y2026
    from s
    union all
    select 'Same period, Dec-04 previous year - Dec 3',
           count_if(submitted_on >= '2024-12-04' and submitted_on < '2025-12-04'),
           count_if(submitted_on >= '2025-12-04' and submitted_on < '2026-12-04')
    from s
)
select comparison, y2025, y2026,
       round((y2026 - y2025) / nullif(y2025, 0) * 100, 1) as pct_change
from w;

-- WITH cycles AS (
--     SELECT submitted_on
--     FROM sage.governance.data_access_submission_dashboard
--     WHERE access_requirement_id IN (
--         9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
--         9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
--         9606268, 9606115, 9605543, 9605351, 9605444, 9605700
--     )
--       AND attempt = 1
--       AND submission_status IN ('Approved', 'Rejected')
-- ),
-- comparison AS (
--     SELECT
--         COUNT_IF(
--             submitted_on >= '2024-12-04'
--             AND submitted_on < '2025-12-04'
--         ) AS cycles_2025,
--         COUNT_IF(
--             submitted_on >= '2025-12-04'
--             AND submitted_on < '2026-12-04'
--         ) AS cycles_2026
--     FROM cycles
-- )
-- SELECT
--     cycles_2025,
--     cycles_2026,
--     cycles_2026 - cycles_2025 AS absolute_change,
--     ROUND(
--         100 * (cycles_2026 - cycles_2025) / NULLIF(cycles_2025, 0), 1
--     ) AS pct_change
-- FROM comparison;
// average review time
-- Past 12 months from the daily aggregate, 18 ARs.
-- Event-dated: received = submitted in period; approved/rejected/reviewed = decided in period.
WITH aggregates AS (
    SELECT
        SUM(received_count) AS received,
        SUM(reviewed_count) AS reviewed,
        SUM(approved_count) AS approved,
        SUM(rejected_count) AS rejected,
        SUM(cancelled_count) AS cancelled,
        ROUND(
            SUM(sum_weekdays_to_review) / NULLIF(SUM(reviewed_count), 0), 2
        ) AS avg_weekdays_to_review,
        ROUND(
            SUM(sum_attempts_to_approval) / NULLIF(SUM(approved_count), 0), 2
        ) AS avg_attempts_per_approval,
        MAX(max_attempt) AS max_attempt
    FROM synapse_data_warehouse.synapse_aggregate.data_access_submission_aggregate
    WHERE agg_period = 'DAILY'
      AND agg_period_start >= '2025-12-04'
      AND agg_period_start < '2026-12-04'
      AND agg_access_requirement_id IN (
          9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
          9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
          9606268, 9606115, 9605543, 9605351, 9605444, 9605700
      )
),
medians AS (
    SELECT
        MEDIAN(weekdays_to_review) AS median_weekdays_to_review,
        MEDIAN(
            IFF(submission_status = 'Approved', attempt, NULL)
        ) AS median_attempts_per_approval
    FROM sage.governance.data_access_submission_dashboard
    WHERE reviewed_on >= '2025-12-04'
      AND reviewed_on < '2026-12-04'
      AND submission_status IN ('Approved', 'Rejected')
      AND access_requirement_id IN (
          9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
          9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
          9606268, 9606115, 9605543, 9605351, 9605444, 9605700
      )
)
SELECT
    received,
    reviewed,
    approved,
    rejected,
    cancelled,
    avg_weekdays_to_review,
    median_weekdays_to_review,
    avg_attempts_per_approval,
    median_attempts_per_approval,
    max_attempt
FROM aggregates
CROSS JOIN medians;


select *
    from sage.governance.data_access_submission_dashboard;
// 5. Community as the engine of sustainability

// Challenges
select
    challenge.id,
    node_latest.name,
    node_latest.id as project_id,
    node_latest.created_by as project_created_by,
    node_latest.created_on as project_created_on,
    node_latest.is_public,
    challenge.team_id as challenge_team_id,
    count(distinct teammember_latest.member_id) as challenge_team_member_count
from
    synapse_data_warehouse.rds_raw.challenge
LEFT JOIN
    synapse_data_warehouse.synapse.node_latest on
    challenge.project_id = node_latest.id
-- LEFT JOIN
--     synapse_data_warehouse.rds_raw.challenge_team on
--     challenge.id = challenge_team.challenge_id
LEFT JOIN
    synapse_data_warehouse.synapse.teammember_latest on
    challenge.team_id = teammember_latest.team_id
WHERE
    node_latest.created_on < $DATE_ANCHOR and
    node_latest.project_id not in (
        3240921,  -- Challenge Widget Testing
        22106184, -- workflow-test-data
        12972533, -- new project with no wiki
        53638793, -- Synapse Forms Trial Project
        26004216, -- Adam's Cool Project
        36261451, -- SynapseTest
        58896701, -- Sample Writeup
        51565244, -- GenUI Demo Project
        46941974, -- shiny-icarus-test
        23567475, -- Nick's Test Project
        7437341,  -- P-CHALLENGE-SMOKE-TEST
        64598014, -- my new challenge project
        22862936, -- robert-foo
        4958045,  -- psmokeChallengeProject1
        65460713, -- hello_world_v0
        25005636, -- demo-challenge
        52941681, -- Challenge Portal Wiki Template
        18058986, -- DREAM Challenge Wiki Template 2.0
        51317219, -- DPE-testing
        12061595, -- Learn to Use Challenges
        4990358,  -- Dark side of the moon
        2775243,  -- A Fancy Project - Foo Bar
        61807396, -- Dream Challenge-dgu_aibio
        50559332, -- Raghava_TB
        25920979, -- synapse-cavatica
        5644795,  -- Digital Mammography Dry Run
        50559333, -- Raghava_Heart
        6044646,  -- DRY RUN DREAM11 - ENCODE-DREAM in vivo Transcription Factor Binding Site Prediction Challenge
        49398467, -- NLP-DREAM-PROV
        51498253, -- GenUI Project
        61833575, -- BraTS 2024 - SPARK_Himalaya
        68328091, -- Brats2025 - Task1 - XCS
        52247952, -- BraTS2023_SPARK_GBEWAA
        7124090,  -- KimsChallenge
        61985619, -- MIDI-B 2024 - IBIS
        61682977, -- PEGS - The312
        62660079, -- MIDI-B 2024 ESI
        61987594, -- LISA 2024 - wooks
        36479617, -- Preterm Birth Prediction- Vaginal Microbiome MSB
        36697515, -- Critical Assessment of Functional Annotation 5
        3851543,  -- Biodalliance integration
        21990734, -- IBM Orchestrator
        53708126,  -- Brain TumorS (BraTS) Challenges
        18077826  -- Grand Challenges
    ) and
    node_latest.name not ilike '%test%'
GROUP BY
    1,2,3,4,5,6,7
    HAVING (count(distinct teammember_latest.member_id) > 2 OR node_latest.is_public);


// use this view to pull synapse specific challenges and query for usage
// count of sage specific challenge project(s) before the date anchor
with sage_challenge_projects as (
    select
        cast(scopes.value as integer) as project_id
    from
        synapse_data_warehouse.synapse.node_latest,
        lateral flatten(input => node_latest.scope_ids) scopes
    where
        node_latest.id = 78862759
)
SELECT
    distinct sage_challenge_projects.project_id
FROM
    sage_challenge_projects
JOIN
    synapse_data_warehouse.synapse.node_latest
    on sage_challenge_projects.project_id = node_latest.id
WHERE
    node_latest.created_on < $DATE_ANCHOR;

// participants, scored, threads
SET CHALLENGE_DATE_ANCHOR = DATE('2026-12-01');

WITH projects AS (
    SELECT DISTINCT CAST(s.value AS INTEGER) AS project_id
    FROM synapse_data_warehouse.synapse.node_latest AS n,
         LATERAL FLATTEN(INPUT => n.scope_ids) AS s
    WHERE n.id = 78862759
),
p AS (
    SELECT pr.project_id
    FROM projects AS pr
    JOIN synapse_data_warehouse.synapse.node_latest AS n
        ON n.id = pr.project_id
    WHERE n.created_on < $DATE_ANCHOR
),
participants AS (
    SELECT
        c.project_id,
        COUNT(DISTINCT gm.member_id) AS n
    FROM synapse_data_warehouse.rds_landing.challenge AS c
    JOIN synapse_data_warehouse.rds_landing.group_members AS gm
        ON gm.group_id = c.team_id
        AND gm.snapshot_date = c.snapshot_date
    WHERE c.snapshot_date = $CHALLENGE_DATE_ANCHOR
    GROUP BY c.project_id
),
subs AS (
    SELECT
        e.content_source AS project_id,
        COUNT(DISTINCT es.id) AS n
    FROM synapse_data_warehouse.rds_landing.evaluation AS e
    JOIN synapse_data_warehouse.rds_landing.evaluation_submission AS es
        ON es.evaluation_id = e.id
        AND es.snapshot_date = e.snapshot_date
    JOIN synapse_data_warehouse.rds_landing.evaluation_submission_status AS ss
        ON ss.id = es.id
        AND ss.snapshot_date = es.snapshot_date
    WHERE e.snapshot_date = $CHALLENGE_DATE_ANCHOR
        AND ss.status = 2  -- SCORED
        AND TO_TIMESTAMP_NTZ(es.created_on, 3) < $DATE_ANCHOR
    GROUP BY e.content_source
),
threads AS (
    SELECT
        f.object_id AS project_id,
        COUNT(DISTINCT t.id) AS n
    FROM synapse_data_warehouse.rds_landing.forum AS f
    JOIN synapse_data_warehouse.rds_landing.discussion_thread AS t
        ON t.forum_id = f.id
        AND t.snapshot_date = f.snapshot_date
    WHERE f.snapshot_date = $CHALLENGE_DATE_ANCHOR
        AND NOT t.is_deleted
        AND t.created_on < $DATE_ANCHOR
    GROUP BY f.object_id
)
SELECT
    COUNT(*) AS n_projects,
    COUNT(pa.n) AS n_with_participant_team,
    ROUND(AVG(pa.n)) AS avg_participants,
    MEDIAN(pa.n) AS median_participants,
    MAX(pa.n) AS max_participants,
    SUM(su.n) AS scored_submissions,
    SUM(th.n) AS threads
FROM p
LEFT JOIN participants AS pa ON pa.project_id = p.project_id
LEFT JOIN subs AS su ON su.project_id = p.project_id
LEFT JOIN threads AS th ON th.project_id = p.project_id;
