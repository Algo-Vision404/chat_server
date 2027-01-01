// Package protocol defines the WebSocket wire format shared by the server,
// the Go client library and (by convention) the web client.
//
// Application frames are JSON text messages with a "type" field. WebSocket
// protocol ping/pong is used for liveness only and never carries application
// data.
package protocol

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Subprotocol is negotiated on the handshake. Browsers authenticate by also
// offering "bearer.<access token>" as a second subprotocol; the server never
// echoes that one back.
const (
	Subprotocol  = "chat.v1"
	BearerPrefix = "bearer."
)

// Heartbeat and watermark contract (normative).
const (
	DefaultWatermarkInterval = 15 * time.Second
	DefaultSnapshotInterval  = 60 * time.Second
	MaxWatermarksPerFrame    = 100
	DefaultSyncPage          = 200
	MaxSyncPage              = 500
)

// StaleTimeout is how long a client waits without any application frame
// before treating the connection as stale: 2.5x the watermark interval.
func StaleTimeout(watermarkInterval time.Duration) time.Duration {
	return watermarkInterval * 5 / 2
}

// Close codes in the private-use range.
const (
	CloseSlowConsumer = 4000
	CloseTokenExpired = 4001
	CloseShuttingDown = 4002
	CloseStale        = 4003
)

// Frame types.
const (
	TypeReady      = "ready"
	TypeWatermarks = "watermarks"
	TypeEvent      = "event"
	TypeAck        = "ack"
	TypeSyncResult = "sync_result"
	TypeTyping     = "typing"
	TypePresence   = "presence"
	TypeInvitation = "invitation"
	TypeError      = "error"

	TypeSend     = "send"
	TypeSync     = "sync"
	TypeEdit     = "edit"
	TypeDelete   = "delete"
	TypeReceipt  = "receipt"
	TypeActivity = "activity"
)

// Event types. All of them consume a per-conversation sequence number.
const (
	EventMessage     = "message"
	EventEdit        = "edit"
	EventDelete      = "delete"
	EventDelivered   = "delivered"
	EventRead        = "read"
	EventMemberJoin  = "member_join"
	EventMemberLeave = "member_leave"
	EventMemberRole  = "member_role"
)

// Error codes.
const (
	ErrNotAMember     = "not_a_member"
	ErrGone           = "gone"
	ErrBadRequest     = "bad_request"
	ErrForbidden      = "forbidden"
	ErrMessageDeleted = "message_deleted"
	ErrNotFound       = "not_found"
	ErrRateLimited    = "rate_limited"
	ErrInternal       = "internal"
	ErrShuttingDown   = "shutting_down"
)

type Watermark struct {
	ConversationID uuid.UUID `json:"conversation_id"`
	LastSeq        int64     `json:"last_seq"`
}

// WatermarkFrame is used for both "ready" and "watermarks". A snapshot may
// span several frames sharing a SnapshotID; Page is zero-based and the last
// page has HasMore=false. Full is true when the snapshot lists every
// conversation the user currently belongs to (ready and periodic full
// snapshots); otherwise it lists only conversations that changed.
type WatermarkFrame struct {
	Type                string      `json:"type"`
	SnapshotID          string      `json:"snapshot_id"`
	Page                int         `json:"page"`
	HasMore             bool        `json:"has_more"`
	Full                bool        `json:"full"`
	Watermarks          []Watermark `json:"watermarks"`
	UserID              *uuid.UUID  `json:"user_id,omitempty"`
	HeartbeatIntervalMS int64       `json:"heartbeat_interval_ms,omitempty"`
}

// Event is the rendering of one committed row of the events table. Live
// fan-out and sync produce it with the same function.
type Event struct {
	EventID        uuid.UUID       `json:"event_id"`
	ConversationID uuid.UUID       `json:"conversation_id"`
	Seq            int64           `json:"seq"`
	Type           string          `json:"type"`
	ActorID        *uuid.UUID      `json:"actor_id,omitempty"`
	MessageID      *uuid.UUID      `json:"message_id,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"created_at"`
}

type EventFrame struct {
	Type  string `json:"type"`
	Event Event  `json:"event"`
}

// Payload shapes, by event type.
type MessagePayload struct {
	Body        string    `json:"body,omitempty"`
	SenderID    uuid.UUID `json:"sender_id"`
	ClientMsgID string    `json:"client_msg_id,omitempty"`
	Deleted     bool      `json:"deleted,omitempty"`
}

type EditPayload struct {
	Body     string    `json:"body,omitempty"`
	EditedAt time.Time `json:"edited_at"`
	Deleted  bool      `json:"deleted,omitempty"`
}

type DeletePayload struct {
	DeletedBy uuid.UUID `json:"deleted_by"`
}

// ReceiptPayload is the payload of "delivered" and "read" events. It moves
// UserID's marker: they have received (or read) every message from others
// with seq <= UpToSeq. Read implies delivered. A message m is read by u
// when u's read marker >= m.seq. Events written before markers existed
// carry "message_seq" instead; clients treat it as up_to_seq.
type ReceiptPayload struct {
	UserID  uuid.UUID `json:"user_id"`
	UpToSeq int64     `json:"up_to_seq"`
}

type MemberPayload struct {
	UserID uuid.UUID  `json:"user_id"`
	Role   string     `json:"role,omitempty"`
	By     *uuid.UUID `json:"by,omitempty"`
	Reason string     `json:"reason,omitempty"` // member_leave: "left" or "removed"
}

type Ack struct {
	Type           string     `json:"type"`
	RequestID      string     `json:"request_id,omitempty"`
	ClientMsgID    string     `json:"client_msg_id,omitempty"`
	ConversationID uuid.UUID  `json:"conversation_id"`
	MessageID      *uuid.UUID `json:"message_id,omitempty"`
	EventID        *uuid.UUID `json:"event_id,omitempty"`
	Seq            int64      `json:"seq,omitempty"`
	CreatedAt      *time.Time `json:"created_at,omitempty"`
	// Duplicate: the request was a retry of an already-committed send.
	Duplicate bool `json:"duplicate,omitempty"`
	// Noop: the request changed nothing (e.g. repeated receipt).
	Noop bool `json:"noop,omitempty"`
}

type SyncResult struct {
	Type           string    `json:"type"`
	RequestID      string    `json:"request_id,omitempty"`
	ConversationID uuid.UUID `json:"conversation_id"`
	Events         []Event   `json:"events"`
	HasMore        bool      `json:"has_more"`
	LastSeq        int64     `json:"last_seq"`
}

type Typing struct {
	Type           string    `json:"type"`
	ConversationID uuid.UUID `json:"conversation_id"`
	UserID         uuid.UUID `json:"user_id"`
	State          string    `json:"state"` // "start" or "stop"
	TTLMS          int64     `json:"ttl_ms,omitempty"`
}

const (
	PresenceOnline  = "online"
	PresenceAway    = "away"
	PresenceOffline = "offline"
)

type Presence struct {
	Type     string     `json:"type"`
	UserID   uuid.UUID  `json:"user_id"`
	Status   string     `json:"status"`
	LastSeen *time.Time `json:"last_seen,omitempty"`
}

// Invitation is sent to a user who has been invited to a conversation, and
// is also the item type of GET /v1/invitations. The invitee is not a member
// (no events, presence or watermarks) until they accept.
type Invitation struct {
	Type              string    `json:"type"`
	ConversationID    uuid.UUID `json:"conversation_id"`
	ConversationType  string    `json:"conversation_type"`
	Title             *string   `json:"title,omitempty"`
	Role              string    `json:"role"`
	InvitedBy         uuid.UUID `json:"invited_by"`
	InvitedByUsername string    `json:"invited_by_username"`
	CreatedAt         time.Time `json:"created_at"`
}

type Error struct {
	Type           string     `json:"type"`
	Code           string     `json:"code"`
	Message        string     `json:"message,omitempty"`
	RequestID      string     `json:"request_id,omitempty"`
	ClientMsgID    string     `json:"client_msg_id,omitempty"`
	ConversationID *uuid.UUID `json:"conversation_id,omitempty"`
	RetryAfterMS   int64      `json:"retry_after_ms,omitempty"`
}

// ClientFrame is the union of all client-to-server frames.
type ClientFrame struct {
	Type           string    `json:"type"`
	RequestID      string    `json:"request_id,omitempty"`
	ConversationID uuid.UUID `json:"conversation_id"`
	ClientMsgID    string    `json:"client_msg_id,omitempty"`
	MessageID      uuid.UUID `json:"message_id"`
	Body           string    `json:"body,omitempty"`
	AfterSeq       int64     `json:"after_seq,omitempty"`
	Limit          int       `json:"limit,omitempty"`
	Kind           string    `json:"kind,omitempty"`      // receipt: "delivered" or "read"
	UpToSeq        int64     `json:"up_to_seq,omitempty"` // receipt: marker target (or give message_id)
	State          string    `json:"state,omitempty"`     // typing: "start" or "stop"
}
