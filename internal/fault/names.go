package fault

// Failure point names on the send path, in execution order.
const (
	SendBeforeCommit = "send.before_commit" // rows inserted, transaction open
	SendAfterCommit  = "send.after_commit"  // committed, not yet published
	SendBeforeAck    = "send.before_ack"    // published, ACK not yet written
	SendAfterAck     = "send.after_ack"     // ACK written
)
