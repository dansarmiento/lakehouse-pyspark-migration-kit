-- DuckDB reference implementation for active CO-45 underpayment detection.
-- Joins active underpaid CO-45 claim lines to effective fee-schedule tolerance windows
-- with exact DECIMAL(18, 2) arithmetic and zero floating-point casts.
--
-- Registered views: claims (loaded with hive_partitioning = false), fee_schedule

WITH active_co45_claims AS (
    SELECT
        CAST(cl.close_month AS VARCHAR) AS close_month
        , CAST(cl.payer_id AS VARCHAR) AS payer_id
        , CAST(cl.provider_id AS VARCHAR) AS provider_id
        , CAST(cl.payer_provider_key AS VARCHAR) AS payer_provider_key
        , cl.service_date
        , CAST(cl.billed_amount AS DECIMAL(18, 2)) AS billed_amount
        , CAST(cl.allowed_amount AS DECIMAL(18, 2)) AS allowed_amount
        , CAST(cl.paid_amount AS DECIMAL(18, 2)) AS paid_amount
        , CAST(cl.contractual_adj_amount AS DECIMAL(18, 2)) AS contractual_adj_amount
    FROM claims AS cl
    WHERE cl.valid_to IS NULL
        AND cl.carc_code = 'CO-45'
        AND CAST(cl.allowed_amount AS DECIMAL(18, 2)) > CAST(cl.paid_amount AS DECIMAL(18, 2))
)
, fee_schedule_window AS (
    SELECT
        CAST(fs.payer_provider_key AS VARCHAR) AS payer_provider_key
        , CAST(fs.underpayment_tolerance_amount AS DECIMAL(18, 2)) AS underpayment_tolerance_amount
        , fs.effective_from
        , fs.effective_to
    FROM fee_schedule AS fs
)
, joined_underpayments AS (
    SELECT
        ac.close_month
        , ac.payer_id
        , ac.provider_id
        , ac.payer_provider_key
        , ac.billed_amount
        , ac.allowed_amount
        , ac.paid_amount
        , ac.contractual_adj_amount
        , CAST(ac.allowed_amount - ac.paid_amount AS DECIMAL(18, 2)) AS underpayment_amount
        , fw.underpayment_tolerance_amount
    FROM active_co45_claims AS ac
    INNER JOIN fee_schedule_window AS fw
        ON ac.payer_provider_key = fw.payer_provider_key
        AND ac.service_date BETWEEN fw.effective_from AND fw.effective_to
)
SELECT
    ju.close_month
    , ju.payer_id
    , ju.provider_id
    , ju.payer_provider_key
    , CAST(COUNT(*) AS BIGINT) AS underpaid_claim_count
    , CAST(
        SUM(
            CASE
                WHEN ju.underpayment_amount > ju.underpayment_tolerance_amount
                    THEN CAST(1 AS BIGINT)
                ELSE CAST(0 AS BIGINT)
            END
        )
        AS BIGINT
    ) AS exceeds_tolerance_claim_count
    , CAST(SUM(ju.billed_amount) AS DECIMAL(18, 2)) AS total_billed_amount
    , CAST(SUM(ju.allowed_amount) AS DECIMAL(18, 2)) AS total_allowed_amount
    , CAST(SUM(ju.paid_amount) AS DECIMAL(18, 2)) AS total_paid_amount
    , CAST(SUM(ju.contractual_adj_amount) AS DECIMAL(18, 2)) AS total_contractual_adj_amount
    , CAST(SUM(ju.underpayment_amount) AS DECIMAL(18, 2)) AS total_co45_underpayment_amount
FROM joined_underpayments AS ju
GROUP BY
    ju.close_month
    , ju.payer_id
    , ju.provider_id
    , ju.payer_provider_key
ORDER BY
    ju.close_month ASC NULLS LAST
    , ju.payer_id ASC NULLS LAST
    , ju.provider_id ASC NULLS LAST
    , ju.payer_provider_key ASC NULLS LAST
;
