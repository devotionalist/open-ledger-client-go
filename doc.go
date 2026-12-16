// Package ledgerclient is the quorum client for open-ledger bookies.
//
// A bookie stores entry bytes. This package chooses write quorums, waits for
// Qa journal acknowledgements, fences, and recovers the ledger tail.
// AppendEntry returns once Qa acks arrive; remaining Qw RPCs drain under
// OPENLEDGER_QW_TAIL backpressure (same semantics as the Rust client).
package ledgerclient
