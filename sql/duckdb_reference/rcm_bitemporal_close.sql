-- DuckDB reference implementation for bi-temporal RCM monthly close aggregation.
-- Filters claim versions active as of the exclusive UTC month-end cutoff T_M
-- and computes exact DECIMAL(18, 2) totals grouped by (service_month, clinic_id, payer_id).
--
-- Registered views: claims (loaded with hive_partitioning = false)
-- Named parameters:
--   $as_of_close_month : VARCHAR ('YYYY-MM')
--   $cutoff_ts_utc     : TIMESTAMPTZ (exclusive UTC first instant of M+1)

WITH filtered_claims AS (
    SELECT
        CAST(strftime(cl.service_date, '%Y-%m') AS VARCHAR) AS service_month
        , CAST(cl.clinic_id AS VARCHAR) AS clinic_id
        , CAST(cl.payer_id AS VARCHAR) AS payer_id
        , CAST(cl.billed_amount AS DECIMAL(18, 2)) AS billed_amount
        , CAST(cl.allowed_amount AS DECIMAL(18, 2)) AS allowed_amount
        , CAST(cl.paid_amount AS DECIMAL(18, 2)) AS paid_amount
        , CAST(cl.contractual_adj_amount AS DECIMAL(18, 2)) AS contractual_adj_amount
        , CAST(cl.carc_code AS VARCHAR) AS carc_code
    FROM claims AS cl
    WHERE cl.close_month <= CAST($as_of_close_month AS VARCHAR)
        AND cl.valid_from < CAST($cutoff_ts_utc AS TIMESTAMPTZ)
        AND (
            cl.valid_to IS NULL
            OR cl.valid_to >= CAST($cutoff_ts_utc AS TIMESTAMPTZ)
        )
)
, aggregated_close AS (
    SELECT
        CAST($as_of_close_month AS VARCHAR) AS as_of_close_month
        , fc.service_month
        , fc.clinic_id
        , fc.payer_id
        , CAST(COUNT(*) AS BIGINT) AS claim_line_count
        , CAST(SUM(fc.billed_amount) AS DECIMAL(18, 2)) AS total_billed_amount
        , CAST(SUM(fc.allowed_amount) AS DECIMAL(18, 2)) AS total_allowed_amount
        , CAST(SUM(fc.paid_amount) AS DECIMAL(18, 2)) AS total_paid_amount
        , CAST(SUM(fc.contractual_adj_amount) AS DECIMAL(18, 2)) AS total_contractual_adj_amount
        , CAST(
            SUM(
                CASE
                    WHEN fc.carc_code = 'CO-45' AND fc.allowed_amount > fc.paid_amount
                        THEN CAST(fc.allowed_amount - fc.paid_amount AS DECIMAL(18, 2))
                    ELSE CAST(0.00 AS DECIMAL(18, 2))
                END
            )
            AS DECIMAL(18, 2)
        ) AS total_co45_underpayment_amount
    FROM filtered_claims AS fc
    GROUP BY
        fc.service_month
        , fc.clinic_id
        , fc.payer_id
)
SELECT
    ac.as_of_close_month
    , ac.service_month
    , ac.clinic_id
    , ac.payer_id
    , ac.claim_line_count
    , ac.total_billed_amount
    , ac.total_allowed_amount
    , ac.total_paid_amount
    , ac.total_contractual_adj_amount
    , ac.total_co45_underpayment_amount
FROM aggregated_close AS ac
ORDER BY
    ac.as_of_close_month ASC NULLS LAST
    , ac.service_month ASC NULLS LAST
    , ac.clinic_id ASC NULLS LAST
    , ac.payer_id ASC NULLS LAST
;
