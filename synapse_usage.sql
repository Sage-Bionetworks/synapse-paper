-- =============================================================================
-- Synapse data warehouse queries for the Synapse paper
--
-- Each query is labelled with the paper section it produces numbers for,
-- e.g. [3.2]. Run the session variables below first: every query uses them.
-- Requires access to Sage Bionetworks' internal Snowflake data warehouse.
-- Co-authored with CoCo.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- Session variables (date anchors)
-- -----------------------------------------------------------------------------

-- Cut-off date for the platform, governance and challenge numbers
-- (Sections 2, 3.1, 3.2 and 5). Queries count data from before this date,
-- so the anchor day itself is not included.
SET DATE_ANCHOR = DATE('2025-08-07');

-- Calendar year of DATE_ANCHOR, for the whole-year numbers in Section 2
SET YEAR_ANCHOR = YEAR($DATE_ANCHOR);

-- Cut-off date for the metadata and portal numbers in Section 4.2 (Table 4).
-- Also exclusive: data from before this date.
SET PORTAL_DATE_ANCHOR = DATE('2026-06-01');

-- Date of the rds_landing snapshot used for the challenge numbers in Section 5
SET CHALLENGE_DATE_ANCHOR = DATE('2026-12-01');


-- -----------------------------------------------------------------------------
-- Conventions used throughout
--
-- Unique files: file handles are deduplicated by S3 location (bucket + key)
--   and MD5, so content referenced by several file handles is counted once.
--
-- File entities as of an anchor date: node_event holds one row per change or
--   snapshot of each entity. The latest row per entity with modified_on before
--   the anchor is its state at that date. Only snapshots taken from 30 days
--   before the anchor onwards are scanned. Queries that measure data volume
--   keep the latest row per entity *and* file handle, so every version of a
--   file is counted.
--
-- Deleted files: after picking the latest row, files whose latest change is a
--   DELETE, or that are in the trash can (syn1681355), are dropped. This has to
--   happen after the latest row is picked. Filtering first would fall back to
--   an older, non-deleted row.
--
-- Section 3.2 and 4.3 access requirements: 18 access requirements are
--   analysed. Their names are listed by the first query in Section 3.2.
-- -----------------------------------------------------------------------------


-- =============================================================================
-- 2. A platform at scale
-- (headline numbers here are also cited in the Abstract and Introduction)
-- =============================================================================

-- [2] Total data stored on Synapse (PB)
-- Unique files uploaded before DATE_ANCHOR that are stored in a bucket
-- (external URL file handles have no bucket). Archived files (marked for
-- garbage collection) and preview images are excluded.
WITH unique_files AS (
    SELECT
        CONCAT(bucket, '/', key) AS s3_url,
        content_md5,
        MAX(content_size) AS content_size
    FROM
        synapse_data_warehouse.synapse.file_latest
    WHERE
        bucket IS NOT NULL
        AND status != 'ARCHIVED'
        AND NOT is_preview
        AND created_on < $DATE_ANCHOR
    GROUP BY
        s3_url,
        content_md5
)
SELECT
    SUM(content_size) / POWER(10, 15) AS size_in_pb
FROM
    unique_files;


-- [2, Figure 1] Data uploaded per year and cumulatively (PB)
-- Same files as the query above, grouped by the year each unique file was
-- first uploaded.
WITH unique_files AS (
    SELECT
        CONCAT(bucket, '/', key) AS s3_url,
        content_md5,
        MAX(content_size) AS content_size,
        MIN(DATE_TRUNC('YEAR', created_on)) AS first_upload_year
    FROM
        synapse_data_warehouse.synapse.file_latest
    WHERE
        bucket IS NOT NULL
        AND status != 'ARCHIVED'
        AND NOT is_preview
        AND created_on < $DATE_ANCHOR
    GROUP BY
        s3_url,
        content_md5
)
SELECT
    first_upload_year,
    SUM(content_size) / POWER(10, 15) AS pb_uploaded_this_year,
    SUM(SUM(content_size) / POWER(10, 15)) OVER (ORDER BY first_upload_year) AS cumulative_pb_uploaded
FROM
    unique_files
GROUP BY
    first_upload_year
ORDER BY
    first_upload_year;


-- [2] Total registered Synapse users
-- Accounts created up to the end of YEAR_ANCHOR.
SELECT
    COUNT(DISTINCT id) AS number_of_users
FROM
    synapse_data_warehouse.synapse_raw.userprofilesnapshot
WHERE
    YEAR(created_on) <= $YEAR_ANCHOR;


-- [2] Synapse accounts created per year, 2012 to YEAR_ANCHOR
WITH unique_users AS (
    SELECT DISTINCT
        id,
        created_on
    FROM
        synapse_data_warehouse.synapse_raw.userprofilesnapshot
    WHERE
        YEAR(created_on) <= $YEAR_ANCHOR
)
SELECT
    YEAR(created_on) AS created_on_year,
    COUNT(*) AS number_of_users_created_accounts
FROM
    unique_users
GROUP BY
    YEAR(created_on)
ORDER BY
    YEAR(created_on);


-- [2] Active users in YEAR_ANCHOR
-- Distinct users who downloaded or uploaded at least one file during the
-- calendar year YEAR_ANCHOR.
WITH active_users AS (
    SELECT
        user_id
    FROM
        synapse_data_warehouse.synapse_event.objectdownload_event
    WHERE
        YEAR(record_date) = $YEAR_ANCHOR
    UNION
    SELECT
        user_id
    FROM
        synapse_data_warehouse.synapse_event.fileupload_event
    WHERE
        YEAR(record_date) = $YEAR_ANCHOR
)
SELECT
    COUNT(DISTINCT user_id) AS users_with_activity
FROM
    active_users;


-- [2] File downloads in YEAR_ANCHOR
-- Download events, distinct files, distinct users, volume downloaded (PB) and
-- average downloads per day for the calendar year YEAR_ANCHOR. Only downloads
-- of file entities that belong to a project are counted.
SELECT
    COUNT(*) AS number_of_downloads,
    COUNT(DISTINCT objectdownload_event.association_object_id) AS number_of_file_entities,
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    SUM(file_latest.content_size) / POWER(10, 15) AS size_in_pb,
    number_of_downloads / 365 AS avg_downloads_per_day
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    YEAR(objectdownload_event.record_date) = $YEAR_ANCHOR
    AND objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.project_id IS NOT NULL;

-- =============================================================================
-- 3. Governance as the operationalization of TRUST and CARE
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 3.1 A spectrum, not a switch
-- -----------------------------------------------------------------------------

-- [3.1] Public files by type of access restriction, as percentages
-- Same files as the query above. Reports what share of public files are
-- controlled, and how many of those public controlled files also have a
-- click-wrap requirement.
WITH file_nodes_at_date_anchor AS (
    -- Latest row of each file entity before DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $DATE_ANCHOR
        AND snapshot_date >= $DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
non_deleted_file_nodes AS (
    -- Drop deleted files and files in the trash can
    SELECT
        *
    FROM
        file_nodes_at_date_anchor
    WHERE
        NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
),
restriction_counts AS (
    SELECT
        COUNT(*) AS total_files,
        COUNT_IF(is_public) AS number_of_public_files,
        COUNT_IF(is_public AND is_controlled AND NOT is_restricted) AS number_of_public_and_only_controlled,
        COUNT_IF(is_public AND is_restricted AND is_controlled) AS number_of_public_and_controlled_and_clickwrap,
        COUNT_IF(is_public AND is_controlled) AS number_of_public_and_controlled
    FROM
        non_deleted_file_nodes
)
SELECT
    restriction_counts.*,
    -- Public files that are controlled, as a share of all public files
    ROUND(
        100.0 * number_of_public_and_controlled / NULLIF(number_of_public_files, 0), 1
    ) AS pct_of_public_files_controlled,
    -- Public controlled files that also have a click-wrap, as a share of public controlled files
    ROUND(
        100.0 * number_of_public_and_controlled_and_clickwrap / NULLIF(number_of_public_and_controlled, 0), 1
    ) AS pct_of_public_controlled_files_with_clickwrap,
    -- Public controlled files with no click-wrap, as a share of public controlled files
    ROUND(
        100.0 * number_of_public_and_only_controlled / NULLIF(number_of_public_and_controlled, 0), 1
    ) AS pct_of_public_controlled_files_without_clickwrap
FROM
    restriction_counts;


-- [3.1] Files marked as open data
-- File entities as of the start of DATE_ANCHOR whose data type is OPEN_DATA.
-- Data types are read from the prod-595 RDS snapshot.
WITH file_nodes_at_date_anchor AS (
    -- Latest row of each file entity before DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $DATE_ANCHOR
        AND snapshot_date >= $DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
non_deleted_file_nodes AS (
    -- Drop deleted files and files in the trash can
    SELECT
        *
    FROM
        file_nodes_at_date_anchor
    WHERE
        NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
)
SELECT
    non_deleted_file_nodes.node_type,
    COUNT(*) AS number_of_open_data_files
FROM
    synapse_data_warehouse.rds_raw.data_type
JOIN
    non_deleted_file_nodes
    ON data_type.object_id = non_deleted_file_nodes.id
WHERE
    data_type.data_type = 'OPEN_DATA'
GROUP BY
    non_deleted_file_nodes.node_type;


-- -----------------------------------------------------------------------------
-- 3.2 The measurable friction of doing this right
-- -----------------------------------------------------------------------------

-- [3.2] Names of the 18 access requirements analysed
-- These IDs are used by every governance query in Sections 3.2 and 4.3.
-- Two access requirements are deliberately left out: 9606506 (staging-only
-- EL-LLFS) and 9606091 (archived ELITE).
SELECT DISTINCT
    id,
    name
FROM
    synapse_data_warehouse.synapse.accessrequirement_latest
WHERE
    id IN (
        9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
        9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
        9606268, 9606115, 9605543, 9605351, 9605444, 9605700
    );


-- [3.2] Review cycles: rejections and resubmissions
-- A data access request can be reviewed over several cycles. Each attempt-1
-- submission starts a new cycle, and later attempts in that cycle are
-- resubmissions. For cycles reviewed before DATE_ANCHOR this counts how
-- many cycles ended approved or rejected, how many were rejected at first
-- review, and how many of those were approved after resubmission. Cancelled
-- submissions are counted separately.
WITH submissions AS (
    SELECT
        data_access_request_id,
        data_access_submission_id,
        attempt,
        submission_status,
        reviewed_on,
        submitted_on
    FROM
        sage.governance.data_access_submission_dashboard
    WHERE
        access_requirement_id IN (
            9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
            9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
            9606268, 9606115, 9605543, 9605351, 9605444, 9605700
        )
),
cancelled_submission_count AS (
    -- Cancelled submissions made before DATE_ANCHOR
    SELECT
        COUNT(*) AS cancelled_submissions
    FROM
        submissions
    WHERE
        submission_status = 'Cancelled'
        AND submitted_on < $DATE_ANCHOR
),
reviewed_submissions AS (
    -- Submissions approved or rejected before DATE_ANCHOR, numbered by
    -- review cycle: a running count of attempt-1 submissions per request
    SELECT
        *,
        SUM(IFF(attempt = 1, 1, 0)) OVER (
            PARTITION BY data_access_request_id
            ORDER BY reviewed_on, data_access_submission_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS submission_cycle
    FROM
        submissions
    WHERE
        submission_status IN ('Approved', 'Rejected')
        AND reviewed_on < $DATE_ANCHOR
),
request_cycles AS (
    -- One row per review cycle, with its first and last review decision
    SELECT
        data_access_request_id,
        submission_cycle,
        FIRST_VALUE(submission_status) OVER (
            PARTITION BY data_access_request_id, submission_cycle
            ORDER BY reviewed_on, data_access_submission_id
        ) AS initial_status,
        submission_status AS final_status,
        attempt AS final_attempt
    FROM
        reviewed_submissions
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY data_access_request_id, submission_cycle
        ORDER BY reviewed_on DESC, data_access_submission_id DESC
    ) = 1
)
SELECT
    COUNT(*) AS total_cycles,
    (SELECT cancelled_submissions FROM cancelled_submission_count) AS cancelled_submissions,
    COUNT_IF(final_status = 'Approved') AS approved_cycles,
    COUNT_IF(final_status = 'Rejected') AS rejected_cycles,
    COUNT_IF(initial_status = 'Approved') AS initially_approved,
    COUNT_IF(initial_status = 'Rejected') AS initially_rejected,
    COUNT_IF(initial_status = 'Rejected' AND final_status = 'Approved') AS rejected_then_approved,
    COUNT_IF(initial_status = 'Rejected' AND final_status = 'Rejected') AS remained_rejected,
    ROUND(100 * rejected_then_approved / NULLIF(initially_rejected, 0), 1) AS pct_rejected_then_approved
FROM
    request_cycles;

-- [3.2] Outcomes of data access submissions
-- Totals over every daily period before DATE_ANCHOR for the 18 access
-- requirements: submissions received, approved, rejected and cancelled, the
-- remainder still pending, and each outcome as a share of submissions received.
WITH submission_totals AS (
    SELECT
        SUM(received_count) AS received,
        SUM(approved_count) AS approved,
        SUM(rejected_count) AS rejected,
        SUM(cancelled_count) AS cancelled
    FROM
        synapse_data_warehouse.synapse_aggregate.data_access_submission_aggregate
    WHERE
        agg_period = 'DAILY'
        AND agg_period_start < $DATE_ANCHOR
        AND agg_access_requirement_id IN (
            9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
            9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
            9606268, 9606115, 9605543, 9605351, 9605444, 9605700
        )
)
SELECT
    received,
    approved,
    rejected,
    cancelled,
    received - approved - rejected - cancelled AS pending,
    ROUND(100 * approved / NULLIF(received, 0), 2) AS pct_approved,
    ROUND(100 * rejected / NULLIF(received, 0), 2) AS pct_rejected,
    ROUND(100 * cancelled / NULLIF(received, 0), 2) AS pct_cancelled,
    ROUND(100 * (received - approved - rejected - cancelled) / NULLIF(received, 0), 2) AS pct_pending
FROM
    submission_totals;



-- [3.2] Rejected submissions, for analysing why submissions are rejected
-- Every rejected submission reviewed before DATE_ANCHOR for the 18
-- access requirements, with the reviewer's reason and the intended data use
-- statement (IDU) from the research project. The output was given to an LLM
-- to group the rejection reasons.
SELECT
    data_access_submission_dashboard.data_access_submission_id,
    data_access_submission_dashboard.submission_status_reason,
    data_access_submission_dashboard.submission_status,
    TO_VARCHAR(research_project.idu, 'UTF-8') AS idu
FROM
    sage.governance.data_access_submission_dashboard
LEFT JOIN
    synapse_data_warehouse.rds_raw.research_project
    ON data_access_submission_dashboard.research_project_id = research_project.id
WHERE
    data_access_submission_dashboard.reviewed_on < $DATE_ANCHOR
    AND data_access_submission_dashboard.submission_status = 'Rejected'
    AND data_access_submission_dashboard.access_requirement_id IN (
        9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
        9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
        9606268, 9606115, 9605543, 9605351, 9605444, 9605700
    );


-- =============================================================================
-- 4. FAIR in practice… and its hidden labor
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 4.2 The metadata gap, and why it matters most
-- -----------------------------------------------------------------------------

-- [4.2] Share of public files with annotations, across all of Synapse
-- Fraction (0 to 1, not a percentage) of public file entities as of the start
-- of PORTAL_DATE_ANCHOR that have at least one annotation, plus the number of
-- public files.
WITH file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
non_deleted_file_nodes AS (
    -- Drop deleted files and files in the trash can
    SELECT
        *
    FROM
        file_nodes_at_portal_date_anchor
    WHERE
        NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
)
SELECT
    COUNT_IF(annotations:annotations != {} AND is_public)
        / NULLIF(COUNT_IF(is_public), 0) AS fraction_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    non_deleted_file_nodes;


-- -----------------------------------------------------------------------------
-- 4.2, Table 4: storage, annotation and downloads per portal
--
-- Each portal has three queries, all as of PORTAL_DATE_ANCHOR:
--   Data volume - total and public size of the portal's files. Every version
--     of every file counts, and each unique file counts once.
--   Annotation  - percentage of the portal's public files (latest version)
--     that have at least one annotation, and the number of public files.
--   Downloads   - unique downloaders, number of downloads and volume
--     downloaded for file entities in the portal's projects, from the start
--     of the download event history (2022-01-01) up to PORTAL_DATE_ANCHOR.
--     earliest_download_date and latest_download_date show the range covered.
--
-- NF-OSI, CCKP and dHealth define their projects through a project view: the
-- portal's projects are the view's scope as of PORTAL_DATE_ANCHOR. The other
-- portals list their project IDs directly.
-- -----------------------------------------------------------------------------

-- [4.2, Table 4] ADTR: data volume (TB)
-- Portal project: syn2580853
WITH file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_versions_at_portal_date_anchor
    WHERE
        project_id IN (2580853)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 12), 2) AS size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_in_tb
FROM
    unique_portal_files;


-- [4.2, Table 4] ADTR: percentage of public files annotated
-- Portal project: syn2580853
WITH file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_nodes_at_portal_date_anchor
    WHERE
        project_id IN (2580853)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] ADTR: unique downloaders and volume downloaded (PB)
-- Portal project: syn2580853
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 15), 2) AS size_in_pb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR
    AND objectdownload_event.project_id IN (2580853);


-- [4.2, Table 4] NF-OSI: data volume (TB)
-- Portal projects: scope of project view syn52677631
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 52677631
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
),
file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        file_versions_at_portal_date_anchor.*
    FROM
        file_versions_at_portal_date_anchor
    JOIN
        portal_projects
        ON file_versions_at_portal_date_anchor.project_id = portal_projects.project_id
    WHERE
        NOT (
            file_versions_at_portal_date_anchor.change_type = 'DELETE'
            OR file_versions_at_portal_date_anchor.benefactor_id = '1681355'
            OR file_versions_at_portal_date_anchor.parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 12), 2) AS size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_in_tb
FROM
    unique_portal_files;


-- [4.2, Table 4] NF-OSI: percentage of public files annotated
-- Portal projects: scope of project view syn52677631
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 52677631
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
),
file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        file_nodes_at_portal_date_anchor.*
    FROM
        file_nodes_at_portal_date_anchor
    JOIN
        portal_projects
        ON file_nodes_at_portal_date_anchor.project_id = portal_projects.project_id
    WHERE
        NOT (
            file_nodes_at_portal_date_anchor.change_type = 'DELETE'
            OR file_nodes_at_portal_date_anchor.benefactor_id = '1681355'
            OR file_nodes_at_portal_date_anchor.parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] NF-OSI: unique downloaders and volume downloaded (TB)
-- Portal projects: scope of project view syn52677631
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 52677631
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
)
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 12), 2) AS size_in_tb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
JOIN
    portal_projects
    ON objectdownload_event.project_id = portal_projects.project_id
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR;


-- [4.2, Table 4] CCKP: data volume (TB)
-- Portal projects: scope of project view syn69808225. The view was created on
-- 09/12/2025, but the projects in its scope were created before 2025.
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 69808225
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT DISTINCT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
),
file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        file_versions_at_portal_date_anchor.*
    FROM
        file_versions_at_portal_date_anchor
    JOIN
        portal_projects
        ON file_versions_at_portal_date_anchor.project_id = portal_projects.project_id
    WHERE
        NOT (
            file_versions_at_portal_date_anchor.change_type = 'DELETE'
            OR file_versions_at_portal_date_anchor.benefactor_id = '1681355'
            OR file_versions_at_portal_date_anchor.parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 12), 2) AS size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_in_tb
FROM
    unique_portal_files;


-- [4.2, Table 4] CCKP: percentage of public files annotated
-- Portal projects: scope of project view syn69808225
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 69808225
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT DISTINCT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
),
file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        file_nodes_at_portal_date_anchor.*
    FROM
        file_nodes_at_portal_date_anchor
    JOIN
        portal_projects
        ON file_nodes_at_portal_date_anchor.project_id = portal_projects.project_id
    WHERE
        NOT (
            file_nodes_at_portal_date_anchor.change_type = 'DELETE'
            OR file_nodes_at_portal_date_anchor.benefactor_id = '1681355'
            OR file_nodes_at_portal_date_anchor.parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] CCKP: unique downloaders and volume downloaded (TB)
-- Portal projects: scope of project view syn69808225
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 69808225
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT DISTINCT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
)
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 12), 2) AS size_in_tb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
JOIN
    portal_projects
    ON objectdownload_event.project_id = portal_projects.project_id
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR;


-- [4.2, Table 4] dHealth: data volume (GB)
-- Portal projects: scope of project view syn21994970
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 21994970
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
),
file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        file_versions_at_portal_date_anchor.*
    FROM
        file_versions_at_portal_date_anchor
    JOIN
        portal_projects
        ON file_versions_at_portal_date_anchor.project_id = portal_projects.project_id
    WHERE
        NOT (
            file_versions_at_portal_date_anchor.change_type = 'DELETE'
            OR file_versions_at_portal_date_anchor.benefactor_id = '1681355'
            OR file_versions_at_portal_date_anchor.parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 9), 2) AS size_in_gb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 9), 2) AS public_size_in_gb
FROM
    unique_portal_files;


-- [4.2, Table 4] dHealth: percentage of public files annotated
-- Portal projects: scope of project view syn21994970
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 21994970
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
),
file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        file_nodes_at_portal_date_anchor.*
    FROM
        file_nodes_at_portal_date_anchor
    JOIN
        portal_projects
        ON file_nodes_at_portal_date_anchor.project_id = portal_projects.project_id
    WHERE
        NOT (
            file_nodes_at_portal_date_anchor.change_type = 'DELETE'
            OR file_nodes_at_portal_date_anchor.benefactor_id = '1681355'
            OR file_nodes_at_portal_date_anchor.parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] dHealth: unique downloaders and volume downloaded (TB)
-- Portal projects: scope of project view syn21994970
WITH portal_view AS (
    -- The project view's latest row before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        id = 21994970
        AND modified_on < $PORTAL_DATE_ANCHOR
    ORDER BY
        modified_on DESC
    LIMIT 1
),
portal_projects AS (
    SELECT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        portal_view,
        LATERAL FLATTEN(INPUT => portal_view.scope_ids) AS view_scope
)
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 12), 2) AS size_in_tb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
JOIN
    portal_projects
    ON objectdownload_event.project_id = portal_projects.project_id
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR;


-- [4.2, Table 4] ARK: data volume (TB)
-- Portal project: syn26710600
WITH file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_versions_at_portal_date_anchor
    WHERE
        project_id IN (26710600)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 12), 2) AS size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_in_tb
FROM
    unique_portal_files;


-- [4.2, Table 4] ARK: percentage of public files annotated
-- Portal project: syn26710600
WITH file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_nodes_at_portal_date_anchor
    WHERE
        project_id IN (26710600)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] ARK: unique downloaders and volume downloaded (TB)
-- Portal project: syn26710600
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 12), 2) AS size_in_tb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR
    AND objectdownload_event.project_id IN (26710600);


-- [4.2, Table 4] Project GENIE: data volume (GB)
-- Portal projects: syn7222066, syn27056172
WITH file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_versions_at_portal_date_anchor
    WHERE
        project_id IN (7222066, 27056172)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 9), 2) AS size_in_gb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 9), 2) AS public_size_in_gb
FROM
    unique_portal_files;


-- [4.2, Table 4] Project GENIE: percentage of public files annotated
-- Portal projects: syn7222066, syn27056172
WITH file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_nodes_at_portal_date_anchor
    WHERE
        project_id IN (7222066, 27056172)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] Project GENIE: unique downloaders and volume downloaded (TB)
-- Portal projects: syn7222066, syn27056172
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 12), 2) AS size_in_tb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR
    AND objectdownload_event.project_id IN (7222066, 27056172);


-- [4.2, Table 4] ELITE: data volume (TB)
-- Portal projects: syn27229419, syn52072575, syn52072939, syn52237024,
-- syn52642213, syn53124793
WITH file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_versions_at_portal_date_anchor
    WHERE
        project_id IN (27229419, 52072575, 52072939, 52237024, 52642213, 53124793)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 12), 2) AS size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_in_tb
FROM
    unique_portal_files;


-- [4.2, Table 4] ELITE: percentage of public files annotated
-- Portal projects: syn27229419, syn52072575, syn52072939, syn52237024,
-- syn52642213, syn53124793
WITH file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_nodes_at_portal_date_anchor
    WHERE
        project_id IN (27229419, 52072575, 52072939, 52237024, 52642213, 53124793)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] ELITE: unique downloaders and volume downloaded (TB)
-- Portal projects: syn27229419, syn52072575, syn52072939, syn52237024,
-- syn52642213, syn53124793
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 12), 2) AS size_in_tb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR
    AND objectdownload_event.project_id IN (27229419, 52072575, 52072939, 52237024, 52642213, 53124793);


-- [4.2, Table 4] ALS Knowledge Portal: data volume (TB)
-- Portal project: syn64892175
WITH file_versions_at_portal_date_anchor AS (
    -- Latest row of each file version before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, file_handle_id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_versions AS (
    -- File versions in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_versions_at_portal_date_anchor
    WHERE
        project_id IN (64892175)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
),
unique_portal_files AS (
    -- One row per unique file and visibility
    SELECT
        CONCAT(file_latest.bucket, '/', file_latest.key) AS s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public,
        MAX(file_latest.content_size) AS max_file_size
    FROM
        portal_file_versions
    JOIN
        synapse_data_warehouse.synapse.file_latest
        ON portal_file_versions.file_handle_id = file_latest.id
    GROUP BY
        s3_url,
        file_latest.content_md5,
        portal_file_versions.is_public
)
SELECT
    ROUND(SUM(max_file_size) / POWER(10, 12), 2) AS size_in_tb,
    ROUND(SUM(CASE WHEN is_public THEN max_file_size ELSE 0 END) / POWER(10, 12), 2) AS public_size_in_tb
FROM
    unique_portal_files;


-- [4.2, Table 4] ALS Knowledge Portal: percentage of public files annotated
-- Portal project: syn64892175
WITH file_nodes_at_portal_date_anchor AS (
    -- Latest row of each file entity before PORTAL_DATE_ANCHOR
    SELECT
        *
    FROM
        synapse_data_warehouse.synapse_event.node_event
    WHERE
        modified_on < $PORTAL_DATE_ANCHOR
        AND snapshot_date >= $PORTAL_DATE_ANCHOR - INTERVAL '30 days'
        AND node_type = 'file'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY change_timestamp DESC, snapshot_timestamp DESC
    ) = 1
),
portal_file_nodes AS (
    -- File entities in the portal's projects, minus deleted and trashed files
    SELECT
        *
    FROM
        file_nodes_at_portal_date_anchor
    WHERE
        project_id IN (64892175)
        AND NOT (
            change_type = 'DELETE'
            OR benefactor_id = '1681355'
            OR parent_id = '1681355'
        )
)
SELECT
    ROUND(
        100.0 * COUNT_IF(annotations:annotations != {} AND is_public) / NULLIF(COUNT_IF(is_public), 0), 2
    ) AS percent_annotated,
    COUNT_IF(is_public) AS number_of_public_files
FROM
    portal_file_nodes;


-- [4.2, Table 4] ALS Knowledge Portal: unique downloaders and volume downloaded (TB)
-- Portal project: syn64892175
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    COUNT(*) AS number_of_downloads,
    ROUND(SUM(file_latest.content_size) / POWER(10, 12), 2) AS size_in_tb,
    MIN(objectdownload_event.record_date) AS earliest_download_date,
    MAX(objectdownload_event.record_date) AS latest_download_date
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.association_object_id IS NOT NULL
    AND objectdownload_event.association_object_type = 'FileEntity'
    AND objectdownload_event.record_date < $PORTAL_DATE_ANCHOR
    AND objectdownload_event.project_id IN (64892175);


-- -----------------------------------------------------------------------------
-- 4.3 Economics of reuse
-- -----------------------------------------------------------------------------

-- [4.3] Data access submission volume, 2025 vs. 2026
-- Submissions for the 18 access requirements, compared two ways:
--   - calendar year 2025 vs. calendar year 2026 (2026 is only partly over)
--   - the 12 months ending 2025-12-03 vs. the 12 months ending 2026-12-03
WITH submissions AS (
    SELECT
        submitted_on
    FROM
        sage.governance.data_access_submission_dashboard
    WHERE
        access_requirement_id IN (
            9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
            9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
            9606268, 9606115, 9605543, 9605351, 9605444, 9605700
        )
),
submission_counts AS (
    SELECT
        'Calendar year (2026 partial)' AS comparison,
        COUNT_IF(YEAR(submitted_on) = 2025) AS submissions_2025,
        COUNT_IF(YEAR(submitted_on) = 2026) AS submissions_2026
    FROM
        submissions
    UNION ALL
    SELECT
        'Same period, Dec-04 previous year - Dec 3' AS comparison,
        COUNT_IF(submitted_on >= '2024-12-04' AND submitted_on < '2025-12-04') AS submissions_2025,
        COUNT_IF(submitted_on >= '2025-12-04' AND submitted_on < '2026-12-04') AS submissions_2026
    FROM
        submissions
)
SELECT
    comparison,
    submissions_2025,
    submissions_2026,
    ROUND((submissions_2026 - submissions_2025) / NULLIF(submissions_2025, 0) * 100, 1) AS pct_change
FROM
    submission_counts;


-- [4.3] Review time and attempts per approval, past 12 months
-- For the 18 access requirements, 2025-12-04 to 2026-12-03:
--   - Totals and averages come from the daily aggregate. Received counts
--     submissions made in the period. Reviewed, approved and rejected count
--     decisions made in the period.
--   - Medians come from the submission dashboard, over submissions approved or
--     rejected in the period.
WITH aggregates AS (
    SELECT
        SUM(received_count) AS received,
        SUM(reviewed_count) AS reviewed,
        SUM(approved_count) AS approved,
        SUM(rejected_count) AS rejected,
        SUM(cancelled_count) AS cancelled,
        ROUND(SUM(sum_weekdays_to_review) / NULLIF(SUM(reviewed_count), 0), 2) AS avg_weekdays_to_review,
        ROUND(SUM(sum_attempts_to_approval) / NULLIF(SUM(approved_count), 0), 2) AS avg_attempts_per_approval,
        MAX(max_attempt) AS max_attempt
    FROM
        synapse_data_warehouse.synapse_aggregate.data_access_submission_aggregate
    WHERE
        agg_period = 'DAILY'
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
        MEDIAN(IFF(submission_status = 'Approved', attempt, NULL)) AS median_attempts_per_approval
    FROM
        sage.governance.data_access_submission_dashboard
    WHERE
        reviewed_on >= '2025-12-04'
        AND reviewed_on < '2026-12-04'
        AND submission_status IN ('Approved', 'Rejected')
        AND access_requirement_id IN (
            9603055, 9605913, 9606644, 9606593, 9606557, 9606541,
            9606508, 9605435, 9605422, 9605255, 9605240, 9606270,
            9606268, 9606115, 9605543, 9605351, 9605444, 9605700
        )
)
SELECT
    aggregates.received,
    aggregates.reviewed,
    aggregates.approved,
    aggregates.rejected,
    aggregates.cancelled,
    aggregates.avg_weekdays_to_review,
    medians.median_weekdays_to_review,
    aggregates.avg_attempts_per_approval,
    medians.median_attempts_per_approval,
    aggregates.max_attempt
FROM
    aggregates
CROSS JOIN
    medians;

-- [4.3] UKB downloads and egress cost, 2023-10-01 to 2023-11-30
-- Unique downloaders, volume downloaded (TB) and estimated egress cost (USD)
-- of all downloads from the UKB project (syn51364943). Egress cost is
-- estimated per GiB at $0.05 (lower bound) and $0.09 (upper bound).
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    SUM(file_latest.content_size) / POWER(10, 12) AS size_in_tb,
    -- Lower-bound estimate: $0.05 per GiB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.05 AS lower_bound_egress_cost_usd,
    -- Upper-bound estimate: $0.09 per GiB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.09 AS upper_bound_egress_cost_usd
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.project_id = 51364943
    AND objectdownload_event.record_date BETWEEN DATE('2023-10-01') AND DATE('2023-11-30');


-- [4.3] UKB downloads and egress cost, calendar year 2024
-- Same as the query above, for 2024-01-01 to 2024-12-31.
SELECT
    COUNT(DISTINCT objectdownload_event.user_id) AS number_of_unique_users,
    SUM(file_latest.content_size) / POWER(10, 12) AS size_in_tb,
    -- Lower-bound estimate: $0.05 per GiB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.05 AS lower_bound_egress_cost_usd,
    -- Upper-bound estimate: $0.09 per GiB
    SUM(file_latest.content_size) / POWER(2, 30) * 0.09 AS upper_bound_egress_cost_usd
FROM
    synapse_data_warehouse.synapse_event.objectdownload_event
LEFT JOIN
    synapse_data_warehouse.synapse.file_latest
    ON objectdownload_event.file_handle_id = file_latest.id
WHERE
    objectdownload_event.project_id = 51364943
    AND objectdownload_event.record_date BETWEEN DATE('2024-01-01') AND DATE('2024-12-31');


-- =============================================================================
-- 5. Community as the engine of sustainability
-- =============================================================================

-- [5] Challenges hosted on Synapse
-- One row per challenge whose project was created before DATE_ANCHOR: the
-- project's name, creator, creation date and visibility, and the number of
-- members in the challenge's participant team. Test, demo and template
-- projects are excluded, and a challenge is only kept if it is public or has
-- more than 2 participants.
SELECT
    challenge.id AS challenge_id,
    node_latest.name AS project_name,
    node_latest.id AS project_id,
    node_latest.created_by AS project_created_by,
    node_latest.created_on AS project_created_on,
    node_latest.is_public,
    challenge.team_id AS challenge_team_id,
    COUNT(DISTINCT teammember_latest.member_id) AS challenge_team_member_count
FROM
    synapse_data_warehouse.rds_raw.challenge
LEFT JOIN
    synapse_data_warehouse.synapse.node_latest
    ON challenge.project_id = node_latest.id
LEFT JOIN
    synapse_data_warehouse.synapse.teammember_latest
    ON challenge.team_id = teammember_latest.team_id
WHERE
    node_latest.created_on < $DATE_ANCHOR
    AND node_latest.project_id NOT IN (
        3240921,   -- Challenge Widget Testing
        22106184,  -- workflow-test-data
        12972533,  -- new project with no wiki
        53638793,  -- Synapse Forms Trial Project
        26004216,  -- Adam's Cool Project
        36261451,  -- SynapseTest
        58896701,  -- Sample Writeup
        51565244,  -- GenUI Demo Project
        46941974,  -- shiny-icarus-test
        23567475,  -- Nick's Test Project
        7437341,   -- P-CHALLENGE-SMOKE-TEST
        64598014,  -- my new challenge project
        22862936,  -- robert-foo
        4958045,   -- psmokeChallengeProject1
        65460713,  -- hello_world_v0
        25005636,  -- demo-challenge
        52941681,  -- Challenge Portal Wiki Template
        18058986,  -- DREAM Challenge Wiki Template 2.0
        51317219,  -- DPE-testing
        12061595,  -- Learn to Use Challenges
        4990358,   -- Dark side of the moon
        2775243,   -- A Fancy Project - Foo Bar
        61807396,  -- Dream Challenge-dgu_aibio
        50559332,  -- Raghava_TB
        25920979,  -- synapse-cavatica
        5644795,   -- Digital Mammography Dry Run
        50559333,  -- Raghava_Heart
        6044646,   -- DRY RUN DREAM11 - ENCODE-DREAM in vivo Transcription Factor Binding Site Prediction Challenge
        49398467,  -- NLP-DREAM-PROV
        51498253,  -- GenUI Project
        61833575,  -- BraTS 2024 - SPARK_Himalaya
        68328091,  -- Brats2025 - Task1 - XCS
        52247952,  -- BraTS2023_SPARK_GBEWAA
        7124090,   -- KimsChallenge
        61985619,  -- MIDI-B 2024 - IBIS
        61682977,  -- PEGS - The312
        62660079,  -- MIDI-B 2024 ESI
        61987594,  -- LISA 2024 - wooks
        36479617,  -- Preterm Birth Prediction- Vaginal Microbiome MSB
        36697515,  -- Critical Assessment of Functional Annotation 5
        3851543,   -- Biodalliance integration
        21990734,  -- IBM Orchestrator
        53708126,  -- Brain TumorS (BraTS) Challenges
        18077826   -- Grand Challenges
    )
    AND node_latest.name NOT ILIKE '%test%'
GROUP BY
    challenge.id,
    node_latest.name,
    node_latest.id,
    node_latest.created_by,
    node_latest.created_on,
    node_latest.is_public,
    challenge.team_id
HAVING
    COUNT(DISTINCT teammember_latest.member_id) > 2
    OR node_latest.is_public;


-- [5] Sage challenge projects
-- Projects in the scope of the Sage challenges project view (syn78862759)
-- that were created before DATE_ANCHOR. The next query uses the same list.
WITH sage_challenge_projects AS (
    SELECT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        synapse_data_warehouse.synapse.node_latest,
        LATERAL FLATTEN(INPUT => node_latest.scope_ids) AS view_scope
    WHERE
        node_latest.id = 78862759
)
SELECT DISTINCT
    sage_challenge_projects.project_id
FROM
    sage_challenge_projects
JOIN
    synapse_data_warehouse.synapse.node_latest
    ON sage_challenge_projects.project_id = node_latest.id
WHERE
    node_latest.created_on < $DATE_ANCHOR;


-- [5] Participation in Sage challenges
-- For the Sage challenge projects above: the number of projects, participants
-- per challenge (members of its participant team), scored evaluation
-- submissions, and discussion forum threads created before DATE_ANCHOR.
-- Challenge, team, evaluation and forum data come from the rds_landing
-- snapshot taken on CHALLENGE_DATE_ANCHOR.
WITH sage_challenge_projects AS (
    SELECT DISTINCT
        CAST(view_scope.value AS INTEGER) AS project_id
    FROM
        synapse_data_warehouse.synapse.node_latest,
        LATERAL FLATTEN(INPUT => node_latest.scope_ids) AS view_scope
    WHERE
        node_latest.id = 78862759
),
sage_challenge_projects_before_date_anchor AS (
    SELECT
        sage_challenge_projects.project_id
    FROM
        sage_challenge_projects
    JOIN
        synapse_data_warehouse.synapse.node_latest
        ON sage_challenge_projects.project_id = node_latest.id
    WHERE
        node_latest.created_on < $DATE_ANCHOR
),
participants AS (
    -- Number of members in each challenge's participant team
    SELECT
        challenge.project_id,
        COUNT(DISTINCT group_members.member_id) AS participant_count
    FROM
        synapse_data_warehouse.rds_landing.challenge
    JOIN
        synapse_data_warehouse.rds_landing.group_members
        ON challenge.team_id = group_members.group_id
        AND challenge.snapshot_date = group_members.snapshot_date
    WHERE
        challenge.snapshot_date = $CHALLENGE_DATE_ANCHOR
    GROUP BY
        challenge.project_id
),
scored_submissions AS (
    -- Scored submissions made before DATE_ANCHOR to each project's evaluation queues
    SELECT
        evaluation.content_source AS project_id,
        COUNT(DISTINCT evaluation_submission.id) AS scored_submission_count
    FROM
        synapse_data_warehouse.rds_landing.evaluation
    JOIN
        synapse_data_warehouse.rds_landing.evaluation_submission
        ON evaluation.id = evaluation_submission.evaluation_id
        AND evaluation.snapshot_date = evaluation_submission.snapshot_date
    JOIN
        synapse_data_warehouse.rds_landing.evaluation_submission_status
        ON evaluation_submission.id = evaluation_submission_status.id
        AND evaluation_submission.snapshot_date = evaluation_submission_status.snapshot_date
    WHERE
        evaluation.snapshot_date = $CHALLENGE_DATE_ANCHOR
        -- Status 2 = SCORED
        AND evaluation_submission_status.status = 2
        -- created_on is stored as epoch milliseconds
        AND TO_TIMESTAMP_NTZ(evaluation_submission.created_on, 3) < $DATE_ANCHOR
    GROUP BY
        evaluation.content_source
),
forum_threads AS (
    -- Discussion threads created before DATE_ANCHOR in each project's forum,
    -- not counting deleted threads
    SELECT
        forum.object_id AS project_id,
        COUNT(DISTINCT discussion_thread.id) AS thread_count
    FROM
        synapse_data_warehouse.rds_landing.forum
    JOIN
        synapse_data_warehouse.rds_landing.discussion_thread
        ON forum.id = discussion_thread.forum_id
        AND forum.snapshot_date = discussion_thread.snapshot_date
    WHERE
        forum.snapshot_date = $CHALLENGE_DATE_ANCHOR
        AND NOT discussion_thread.is_deleted
        AND discussion_thread.created_on < $DATE_ANCHOR
    GROUP BY
        forum.object_id
)
SELECT
    COUNT(*) AS number_of_projects,
    COUNT(participants.participant_count) AS number_of_projects_with_participant_team,
    ROUND(AVG(participants.participant_count)) AS avg_participants,
    MEDIAN(participants.participant_count) AS median_participants,
    MAX(participants.participant_count) AS max_participants,
    SUM(scored_submissions.scored_submission_count) AS total_scored_submissions,
    SUM(forum_threads.thread_count) AS total_threads
FROM
    sage_challenge_projects_before_date_anchor
LEFT JOIN
    participants
    ON sage_challenge_projects_before_date_anchor.project_id = participants.project_id
LEFT JOIN
    scored_submissions
    ON sage_challenge_projects_before_date_anchor.project_id = scored_submissions.project_id
LEFT JOIN
    forum_threads
    ON sage_challenge_projects_before_date_anchor.project_id = forum_threads.project_id;
