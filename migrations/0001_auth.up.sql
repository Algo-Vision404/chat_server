CREATE TABLE users (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    username    text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    -- Persisted presence: set when the user's last connection goes offline.
    last_seen   timestamptz,
    CONSTRAINT users_username_len CHECK (char_length(username) BETWEEN 3 AND 32)
);
CREATE UNIQUE INDEX users_username_lower ON users (lower(username));

CREATE TABLE credentials (
    user_id       uuid PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    password_hash text NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT now()
);

-- One row per issued token pair. A refresh rotates the row: the old row gets
-- rotated_at + revoked_at and a new row is inserted in the same family.
-- Presenting a refresh token whose row has rotated_at set is reuse, and
-- revokes the whole family.
CREATE TABLE sessions (
    id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id            uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    family_id          uuid NOT NULL,
    access_hash        bytea NOT NULL UNIQUE,
    refresh_hash       bytea NOT NULL UNIQUE,
    access_expires_at  timestamptz NOT NULL,
    refresh_expires_at timestamptz NOT NULL,
    created_at         timestamptz NOT NULL DEFAULT now(),
    rotated_at         timestamptz,
    revoked_at         timestamptz
);
CREATE INDEX sessions_family ON sessions (family_id);
CREATE INDEX sessions_user ON sessions (user_id);

CREATE TABLE user_settings (
    user_id              uuid PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    last_seen_visibility text NOT NULL DEFAULT 'members'
        CHECK (last_seen_visibility IN ('members', 'nobody'))
);
