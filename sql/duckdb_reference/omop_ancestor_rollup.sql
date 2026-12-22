-- DuckDB reference implementation for OMOP CDM concept-ancestor cohort rollups.
-- Enforces zero spend fanout on multi-parent DAGs, active claims (valid_to IS NULL),
-- exact DECIMAL(18, 2) monetary precision, and small-cell suppression (default min_cell_size = 10).
--
-- Registered views: concept, concept_ancestor, encounters, claims
-- Named parameters:
--   $ancestor_concept_ids  : BIGINT[]
--   $vocabulary_version    : VARCHAR
--   $min_cell_size         : BIGINT
--   $care_setting_filter   : VARCHAR (nullable)

WITH requested_ancestors AS (
    SELECT DISTINCT
        CAST(unnested.ancestor_id AS BIGINT) AS ancestor_concept_id
    FROM (
        SELECT UNNEST(CAST($ancestor_concept_ids AS BIGINT[])) AS ancestor_id
    ) AS unnested
)
, anchors AS (
    SELECT
        CAST(c.concept_id AS BIGINT) AS ancestor_concept_id
        , CAST(MIN(c.concept_name) AS VARCHAR) AS ancestor_concept_name
    FROM concept AS c
    INNER JOIN requested_ancestors AS ra
        ON CAST(c.concept_id AS BIGINT) = ra.ancestor_concept_id
    WHERE c.vocabulary_version = CAST($vocabulary_version AS VARCHAR)
    GROUP BY
        CAST(c.concept_id AS BIGINT)
)
, edges AS (
    SELECT DISTINCT
        CAST(ca.ancestor_concept_id AS BIGINT) AS ancestor_concept_id
        , CAST(ca.descendant_concept_id AS BIGINT) AS descendant_concept_id
    FROM concept_ancestor AS ca
    INNER JOIN requested_ancestors AS ra
        ON CAST(ca.ancestor_concept_id AS BIGINT) = ra.ancestor_concept_id
)
, filtered_encounters AS (
    SELECT
        CAST(e.encounter_id AS VARCHAR) AS encounter_id
        , CAST(e.synthetic_patient_id AS VARCHAR) AS synthetic_patient_id
        , CAST(e.primary_concept_id AS BIGINT) AS primary_concept_id
    FROM encounters AS e
    WHERE (
        CAST($care_setting_filter AS VARCHAR) IS NULL
        OR e.care_setting = CAST($care_setting_filter AS VARCHAR)
    )
)
, matched_encounters AS (
    SELECT
        ed.ancestor_concept_id
        , ed.descendant_concept_id
        , fe.synthetic_patient_id
        , fe.encounter_id
    FROM edges AS ed
    INNER JOIN filtered_encounters AS fe
        ON ed.descendant_concept_id = fe.primary_concept_id
)
, encounter_metrics AS (
    SELECT
        me.ancestor_concept_id
        , CAST(COUNT(DISTINCT me.descendant_concept_id) AS BIGINT) AS matched_descendant_concepts
        , CAST(COUNT(DISTINCT me.synthetic_patient_id) AS BIGINT) AS raw_patient_count
        , CAST(COUNT(DISTINCT me.encounter_id) AS BIGINT) AS encounter_count
    FROM matched_encounters AS me
    GROUP BY
        me.ancestor_concept_id
)
, patient_active_paid AS (
    SELECT
        CAST(cl.synthetic_patient_id AS VARCHAR) AS synthetic_patient_id
        , CAST(
            SUM(CAST(cl.paid_amount AS DECIMAL(18, 2)))
            AS DECIMAL(18, 2)
        ) AS patient_paid_amount
    FROM claims AS cl
    WHERE cl.valid_to IS NULL
    GROUP BY
        CAST(cl.synthetic_patient_id AS VARCHAR)
)
, cohort_patients AS (
    SELECT DISTINCT
        me.ancestor_concept_id
        , me.synthetic_patient_id
    FROM matched_encounters AS me
)
, spend_metrics AS (
    SELECT
        cp.ancestor_concept_id
        , CAST(
            COALESCE(SUM(pap.patient_paid_amount), CAST(0.00 AS DECIMAL(18, 2)))
            AS DECIMAL(18, 2)
        ) AS total_paid_amount
    FROM cohort_patients AS cp
    LEFT JOIN patient_active_paid AS pap
        ON cp.synthetic_patient_id = pap.synthetic_patient_id
    GROUP BY
        cp.ancestor_concept_id
)
, combined AS (
    SELECT
        a.ancestor_concept_id
        , a.ancestor_concept_name
        , CAST(COALESCE(em.matched_descendant_concepts, 0) AS BIGINT) AS matched_descendant_concepts
        , CAST(COALESCE(em.raw_patient_count, 0) AS BIGINT) AS raw_patient_count
        , CAST(COALESCE(em.encounter_count, 0) AS BIGINT) AS encounter_count
        , CAST(
            COALESCE(sm.total_paid_amount, CAST(0.00 AS DECIMAL(18, 2)))
            AS DECIMAL(18, 2)
        ) AS total_paid_amount
    FROM anchors AS a
    LEFT JOIN encounter_metrics AS em
        ON a.ancestor_concept_id = em.ancestor_concept_id
    LEFT JOIN spend_metrics AS sm
        ON a.ancestor_concept_id = sm.ancestor_concept_id
)
SELECT
    c.ancestor_concept_id
    , c.ancestor_concept_name
    , c.matched_descendant_concepts
    , CASE
        WHEN c.raw_patient_count > 0 AND c.raw_patient_count < CAST($min_cell_size AS BIGINT)
            THEN CAST(NULL AS BIGINT)
        ELSE c.raw_patient_count
    END AS distinct_patient_count
    , CAST(
        c.raw_patient_count > 0 AND c.raw_patient_count < CAST($min_cell_size AS BIGINT)
        AS BOOLEAN
    ) AS suppressed
    , c.encounter_count
    , c.total_paid_amount
FROM combined AS c
ORDER BY
    c.ancestor_concept_id ASC NULLS LAST
;
