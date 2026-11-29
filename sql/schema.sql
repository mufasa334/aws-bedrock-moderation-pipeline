CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id VARCHAR(64) PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dataset_source VARCHAR(255) NOT NULL,
    random_seed INT,
    sample_size INT NOT NULL,
    model_id VARCHAR(128) NOT NULL,
    prompt_version VARCHAR(32) NOT NULL
);

ALTER TABLE pipeline_runs ADD COLUMN IF NOT EXISTS random_seed INT;
DROP TABLE IF EXISTS comment_predictions;

-- Table 1: Comments (source identifier and text)
CREATE TABLE IF NOT EXISTS comments (
    comment_id VARCHAR(64) PRIMARY KEY,
    comment_text TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Optional reference table for offline accuracy checks (never sent to SQS/Bedrock)
CREATE TABLE IF NOT EXISTS ground_truth_labels (
    comment_id VARCHAR(64) PRIMARY KEY REFERENCES comments(comment_id),
    toxic SMALLINT NOT NULL CHECK (toxic IN (0, 1)),
    severe_toxic SMALLINT NOT NULL CHECK (severe_toxic IN (0, 1)),
    obscene SMALLINT NOT NULL CHECK (obscene IN (0, 1)),
    threat SMALLINT NOT NULL CHECK (threat IN (0, 1)),
    insult SMALLINT NOT NULL CHECK (insult IN (0, 1)),
    identity_hate SMALLINT NOT NULL CHECK (identity_hate IN (0, 1))
);

-- Table 2: Classification results (6 predicted labels + run metadata)
CREATE TABLE IF NOT EXISTS classification_results (
    result_id SERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL REFERENCES pipeline_runs(run_id),
    comment_id VARCHAR(64) NOT NULL REFERENCES comments(comment_id),
    toxic SMALLINT NOT NULL CHECK (toxic IN (0, 1)),
    severe_toxic SMALLINT NOT NULL CHECK (severe_toxic IN (0, 1)),
    obscene SMALLINT NOT NULL CHECK (obscene IN (0, 1)),
    threat SMALLINT NOT NULL CHECK (threat IN (0, 1)),
    insult SMALLINT NOT NULL CHECK (insult IN (0, 1)),
    identity_hate SMALLINT NOT NULL CHECK (identity_hate IN (0, 1)),
    requires_review SMALLINT NOT NULL CHECK (requires_review IN (0, 1)),
    reasoning TEXT NOT NULL,
    model_id VARCHAR(128) NOT NULL,
    latency_ms INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_run_comment UNIQUE (run_id, comment_id)
);

CREATE INDEX IF NOT EXISTS idx_results_run_review
    ON classification_results (run_id, requires_review);