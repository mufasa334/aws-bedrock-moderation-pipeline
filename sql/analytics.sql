-- Query 1: For one selected run, return each comment requiring review with its text and all six labels
SELECT
    c.comment_id,
    c.comment_text,
    cr.toxic,
    cr.severe_toxic,
    cr.obscene,
    cr.threat,
    cr.insult,
    cr.identity_hate
FROM classification_results cr
JOIN comments c ON cr.comment_id = c.comment_id
WHERE cr.run_id = 'REPLACE_WITH_RUN_ID'
  AND cr.requires_review = 1
ORDER BY cr.result_id;

-- Query 2: Number successfully classified, number requiring review, and percentage requiring review (NULL if 0)
SELECT
    COUNT(*) AS successfully_classified,
    COALESCE(SUM(requires_review), 0) AS requiring_review,
    ROUND(100.0 * SUM(requires_review) / NULLIF(COUNT(*), 0), 2) AS pct_requiring_review
FROM classification_results
WHERE run_id = 'REPLACE_WITH_RUN_ID';

-- Query 3: Positive count for each of the six labels, including labels with zero positives
WITH label_catalog(label_name) AS (
    VALUES
        ('toxic'),
        ('severe_toxic'),
        ('obscene'),
        ('threat'),
        ('insult'),
        ('identity_hate')
)
SELECT
    lc.label_name,
    COALESCE(SUM(
        CASE lc.label_name
            WHEN 'toxic' THEN cr.toxic
            WHEN 'severe_toxic' THEN cr.severe_toxic
            WHEN 'obscene' THEN cr.obscene
            WHEN 'threat' THEN cr.threat
            WHEN 'insult' THEN cr.insult
            WHEN 'identity_hate' THEN cr.identity_hate
        END
    ), 0) AS positive_count
FROM label_catalog lc
LEFT JOIN classification_results cr
    ON cr.run_id = 'REPLACE_WITH_RUN_ID'
GROUP BY lc.label_name
ORDER BY positive_count DESC, lc.label_name;