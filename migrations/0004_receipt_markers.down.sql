-- Per-message receipt rows cannot be rebuilt from markers; the table is
-- recreated empty.
CREATE TABLE receipts (
    message_id   uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    user_id      uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    delivered_at timestamptz,
    read_at      timestamptz,
    PRIMARY KEY (message_id, user_id)
);

DROP INDEX IF EXISTS messages_conversation_seq;

ALTER TABLE members
    DROP COLUMN IF EXISTS read_seq,
    DROP COLUMN IF EXISTS delivered_seq;
