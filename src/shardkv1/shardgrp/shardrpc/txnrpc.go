package shardrpc

import (
	"6.5840/kvsrv1/rpc"
)

// Transaction support.
//
// A transaction is identified by a TxnID chosen by the client that
// coordinates it.  Locks are stored by the shard groups in their replicated
// state (two-phase locking), and the client runs two-phase commit: it asks
// every participating group to prepare, and only when all of them voted yes
// does it tell them to commit.
//
// All of these RPCs go through the replicated state machine, so a group that
// loses its leader does not lose locks or prepared transactions, and a
// repeated RPC is harmless.

type TxnID uint64

// Errors reported by the transaction RPCs.  They are passed around as
// rpc.Err values so that a clerk can report them without inventing a second
// error type.
const (
	// ErrTxnConflict means the key is locked by another transaction; the
	// caller has to abort and retry (no-wait two-phase locking).
	ErrTxnConflict = rpc.Err("ErrTxnConflict")
	// ErrTxnAborted means this transaction was already aborted at the group,
	// so the group votes no.
	ErrTxnAborted = rpc.Err("ErrTxnAborted")
	// ErrTxnRetry is a transient failure (for example the shard moved); the
	// operation can be retried.
	ErrTxnRetry = rpc.Err("ErrTxnRetry")
)

// TxnWrite is a buffered write handed to the participants during prepare.
type TxnWrite struct {
	Key   string
	Value string
}

// TxnLockArgs asks a group to lock one key for a transaction.  Write
// requests the lock in write mode (and upgrades a read lock the same
// transaction already holds).
type TxnLockArgs struct {
	Txn   TxnID
	Key   string
	Write bool
}

// TxnLockReply returns the value the key had when the lock was granted, so
// that a read inside the transaction sees a consistent snapshot.
type TxnLockReply struct {
	Value   string
	Version rpc.Tversion
	Err     rpc.Err
}

// TxnPrepareArgs carries the writes of a transaction to a participant.  The
// participant stores them and votes yes, unless it has already aborted this
// transaction.
type TxnPrepareArgs struct {
	Txn    TxnID
	Writes []TxnWrite
}

type TxnPrepareReply struct {
	Err rpc.Err
}

// TxnCommitArgs applies the prepared writes and releases all locks of the
// transaction at this group.
type TxnCommitArgs struct {
	Txn TxnID
}

type TxnCommitReply struct {
	Err rpc.Err
}

// TxnAbortArgs throws away the prepared writes and releases all locks of the
// transaction at this group.
type TxnAbortArgs struct {
	Txn TxnID
}

type TxnAbortReply struct {
	Err rpc.Err
}
