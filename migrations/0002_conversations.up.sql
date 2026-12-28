CREATE TABLE conversations (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    type        text NOT NULL CHECK (type IN ('dm', 'group')),
    title       text,
    -- "<smaller uuid>:<larger uuid>" for DMs; enforces one DM per user pair.
    dm_key      text UNIQUE,
    -- Per-conversation sequence counter. Only ever advanced while holding the
    -- row lock inside the transaction that inserts the event, so it is gapless.
    last_seq    bigint NOT NULL DEFAULT 0,
    created_by  uuid REFERENCES users(id),
    created_at  timestamptz NOT NULL DEFAULT now(),
    deleted_at  timestamptz,
    CONSTRAINT conversations_dm_key CHECK ((type = 'dm') = (dm_key IS NOT NULL))
);

CREATE TABLE members (
    conversation_id uuid NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    user_id         uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role            text NOT NULL CHECK (role IN ('owner', 'admin', 'member')),
    joined_at       timestamptz NOT NULL DEFAULT now(),
    left_at         timestamptz,
    PRIMARY KEY (conversation_id, user_id)
);
CREATE INDEX members_active_user ON members (user_id, conversation_id) WHERE left_at IS NULL;

CREATE TABLE messages (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id uuid NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    sender_id       uuid NOT NULL REFERENCES users(id),
    client_msg_id   text NOT NULL,
    seq             bigint NOT NULL,
    body            text NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    edited_at       timestamptz,
    deleted_at      timestamptz,
    deleted_by      uuid REFERENCES users(id),
    CONSTRAINT messages_idempotency UNIQUE (conversation_id, sender_id, client_msg_id)
);

CREATE TABLE events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id uuid NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    seq             bigint NOT NULL,
    type            text NOT NULL CHECK (type IN (
                        'message', 'edit', 'delete', 'delivered', 'read',
                        'member_join', 'member_leave', 'member_role')),
    actor_id        uuid REFERENCES users(id),
    message_id      uuid REFERENCES messages(id),
    payload         jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT events_conversation_seq UNIQUE (conversation_id, seq)
);
CREATE INDEX events_message ON events (message_id) WHERE message_id IS NOT NULL;

CREATE TABLE receipts (
    message_id   uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    user_id      uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    delivered_at timestamptz,
    read_at      timestamptz,
    PRIMARY KEY (message_id, user_id)
);
