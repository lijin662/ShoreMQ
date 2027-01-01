CREATE SCHEMA IF NOT EXISTS practice;
CREATE TABLE IF NOT EXISTS practice.events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    profile_id uuid NOT NULL REFERENCES guest_profiles(id) ON DELETE CASCADE,
    attempt_id uuid NOT NULL,
    question text NOT NULL, skill text NOT NULL, correct boolean NOT NULL,
    submitted timestamptz NOT NULL DEFAULT now(),
    batch uuid, applied boolean NOT NULL DEFAULT false,
    UNIQUE(profile_id,attempt_id)
);
CREATE INDEX IF NOT EXISTS unassigned ON practice.events(id) WHERE batch IS NULL;
CREATE INDEX IF NOT EXISTS outstanding ON practice.events(batch) WHERE NOT applied;
CREATE TABLE IF NOT EXISTS practice.batches (
    id uuid PRIMARY KEY, retry_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS due_batches ON practice.batches(retry_at);
CREATE TABLE IF NOT EXISTS practice.daily (
    profile_id uuid REFERENCES guest_profiles(id) ON DELETE CASCADE,
    day date, skill text, total bigint NOT NULL, errors bigint NOT NULL,
    PRIMARY KEY(profile_id,day,skill)
);
