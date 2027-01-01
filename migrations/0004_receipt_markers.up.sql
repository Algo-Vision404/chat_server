-- Receipts become per-member markers: "I have received / read every
-- message from others up to seq N". One marker update replaces a receipt
-- row (and an event) per message per reader, so a group's receipt traffic
-- no longer grows with messages x members.
ALTER TABLE members
    ADD COLUMN delivered_seq bigint NOT NULL DEFAULT 0,
    ADD COLUMN read_seq      bigint NOT NULL DEFAULT 0;

-- Resolves "latest message from someone else at or below seq N".
CREATE INDEX messages_conversation_seq ON messages (conversation_id, seq);

-- Carry existing per-message receipts over as markers.
UPDATE members m
SET delivered_seq = COALESCE(r.delivered, 0),
    read_seq      = COALESCE(r.read, 0)
FROM (
    SELECT msg.conversation_id, rc.user_id,
           max(msg.seq) FILTER (WHERE rc.delivered_at IS NOT NULL) AS delivered,
           max(msg.seq) FILTER (WHERE rc.read_at IS NOT NULL)      AS read
    FROM receipts rc JOIN messages msg ON msg.id = rc.message_id
    GROUP BY msg.conversation_id, rc.user_id
) r
WHERE m.conversation_id = r.conversation_id AND m.user_id = r.user_id;

UPDATE members SET delivered_seq = read_seq WHERE read_seq > delivered_seq;

DROP TABLE receipts;
