package shardkv

//
// Transactions for the sharded key/value service.
//
// A transaction touches keys in any number of shards, so the groups that own
// those shards have to agree on whether it commits.  The clerk that started
// the transaction is the coordinator:
//
//  1. For every key the transaction reads it takes a read lock, and for every
//     key it writes it takes a write lock (grown to a write lock if the same
//     transaction already read the key).  Locks are taken at the group that
//     currently owns the key's shard, and the group returns the value the key
//     had when the lock was granted, so reads see a consistent snapshot.
//
//  2. On Commit the coordinator runs two-phase commit: it asks every
//     participating group to prepare (store the writes and promise to commit
//     them), and only if all of them vote yes does it tell them to commit.
//     Otherwise it aborts at all of them, which throws the writes away.
//
// Locking is "no-wait": a lock request that conflicts with another
// transaction fails immediately instead of waiting, so two transactions can
// never wait for each other and there is no deadlock.  The loser aborts and
// retries.  Locks are held until commit or abort (strict two-phase locking),
// which is what keeps other clients from seeing a half-applied transaction:
// a Get/Put for a locked key waits, and a reconfiguration may not freeze a
// shard that a transaction is using.
//

import (
	"math/rand"
	"slices"
	"sync/atomic"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

// Errors reported by a transaction.
const (
	// ErrTxnConflict means another transaction holds a key this transaction
	// needs.  The transaction has been aborted, and starting it over is
	// likely to succeed.
	ErrTxnConflict = shardgrp.ErrTxnConflict
	// ErrTxnAborted means the transaction had already ended, here or at a
	// group, and can no longer be used.
	ErrTxnAborted = shardgrp.ErrTxnAborted
	// ErrTxnClosed means the transaction was already committed or aborted.
	ErrTxnClosed = rpc.Err("ErrTxnClosed")
)

// txnSeq hands out transaction identifiers; it starts at a random value so
// that clerks in different processes do not choose the same numbers.
var txnSeq atomic.Uint64

func init() {
	txnSeq.Store(rand.Uint64())
}

func nextTxnID() shardrpc.TxnID {
	return shardrpc.TxnID(txnSeq.Add(1))
}

// txnRead is what a read lock saw when the transaction took it.
type txnRead struct {
	value  string
	ver    rpc.Tversion
	exists bool
}

// Txn is a transaction over any number of keys and shards.  It is not safe
// for concurrent use by several goroutines.
type Txn struct {
	ck *Clerk
	id shardrpc.TxnID

	reads  map[string]txnRead     // keys read, as of the moment they were locked
	writes map[string]string      // buffered writes, applied on commit
	keyGid map[string]tester.Tgid // group that holds the lock on a key
	parts  map[tester.Tgid]bool   // groups that may hold state for this transaction
	closed bool
}

// Begin starts a transaction.  It does not talk to any group; groups are
// contacted by the first Get or Put on a key.
func (ck *Clerk) Begin() *Txn {
	return &Txn{
		ck:     ck,
		id:     nextTxnID(),
		reads:  make(map[string]txnRead),
		writes: make(map[string]string),
		keyGid: make(map[string]tester.Tgid),
		parts:  make(map[tester.Tgid]bool),
	}
}

// ID returns the identifier this transaction uses at the groups.
func (t *Txn) ID() shardrpc.TxnID {
	return t.id
}

// Closed reports whether the transaction already committed or aborted.
func (t *Txn) Closed() bool {
	return t.closed
}

// Get returns the value of key as of the transaction's snapshot, including
// writes this transaction has already buffered for the key.
//
// If the key cannot be read the transaction is aborted and the error says
// why; the caller can start over.
func (t *Txn) Get(key string) (string, rpc.Err) {
	if t.closed {
		return "", ErrTxnClosed
	}
	if v, ok := t.writes[key]; ok {
		// read your own writes
		return v, rpc.OK
	}
	if _, ok := t.reads[key]; !ok {
		if err := t.lock(key, false); err != rpc.OK {
			t.Abort()
			return "", err
		}
	}
	r := t.reads[key]
	if !r.exists {
		return "", rpc.ErrNoKey
	}
	return r.value, rpc.OK
}

// Put buffers key=value for the transaction and takes a write lock on the key,
// which also makes the value visible to later Gets in the same transaction.
//
// If the lock cannot be taken the transaction is aborted and the error says
// why; the caller can start over.
func (t *Txn) Put(key string, value string) rpc.Err {
	if t.closed {
		return ErrTxnClosed
	}
	if _, ok := t.writes[key]; !ok {
		if err := t.lock(key, true); err != rpc.OK {
			t.Abort()
			return err
		}
	}
	t.writes[key] = value
	return rpc.OK
}

// lock takes a read or write lock on key at the group that owns its shard.
func (t *Txn) lock(key string, write bool) rpc.Err {
	shard := shardcfg.Key2Shard(key)
	deadline := time.Now().Add(shardgrp.TxnLockBudget)

	for {
		rck, gid := t.ck.getRck(shard)
		if rck == nil || gid == 0 {
			// the shard is unassigned, which a reconfiguration can fix
			if time.Now().After(deadline) {
				return rpc.ErrWrongGroup
			}
			time.Sleep(retryInterval)
			continue
		}

		// Remember the group before sending the request: the group applies
		// the lock before it replies, so a lost reply leaves us holding a
		// lock whose group we would otherwise not know to abort.
		t.parts[gid] = true

		val, ver, err := rck.TxnLock(t.id, key, write)
		switch err {
		case rpc.OK:
			t.reads[key] = txnRead{value: val, ver: ver, exists: ver != 0}
			t.keyGid[key] = gid
			return rpc.OK
		case rpc.ErrWrongGroup:
			// the shard moved to another group; look up the new owner
		default:
			return err
		}

		if time.Now().After(deadline) {
			return rpc.ErrWrongGroup
		}
		time.Sleep(retryInterval)
	}
}

// Commit runs two-phase commit over the participating groups.  On rpc.OK
// every write of the transaction is visible and all its locks are released.
// On ErrTxnConflict the transaction was aborted because another transaction
// held one of its keys, and it can be retried from the beginning.
func (t *Txn) Commit() rpc.Err {
	if t.closed {
		return ErrTxnClosed
	}

	// the writes of each group, in the order of the keys
	gids := make([]tester.Tgid, 0, len(t.parts))
	for gid := range t.parts {
		gids = append(gids, gid)
	}
	slices.Sort(gids)

	byGid := make(map[tester.Tgid][]shardrpc.TxnWrite)
	for k, v := range t.writes {
		gid, ok := t.keyGid[k]
		if !ok {
			t.Abort()
			return ErrTxnAborted
		}
		byGid[gid] = append(byGid[gid], shardrpc.TxnWrite{Key: k, Value: v})
	}

	// Phase one: every participant stores the writes and votes.  A group may
	// be a participant without writes (a read-only participant); it still has
	// to vote, because its read locks may not be released before the commit.
	for _, gid := range gids {
		rck := t.grp(gid)
		if rck == nil {
			t.Abort()
			return rpc.ErrWrongGroup
		}
		if err := rck.TxnPrepare(t.id, byGid[gid]); err != rpc.OK {
			// somebody voted no, so the transaction cannot commit anywhere
			t.Abort()
			return err
		}
	}

	// Phase two: the decision is commit, so it is applied at every
	// participant.  Repeating it is harmless, which is what makes a lost
	// reply safe.
	err := rpc.Err(rpc.OK)
	for _, gid := range gids {
		rck := t.grp(gid)
		if rck == nil {
			err = rpc.ErrWrongGroup
			continue
		}
		if e := rck.TxnCommit(t.id); e != rpc.OK {
			err = e
		}
	}
	t.close()
	return err
}

// Abort throws the transaction away and releases its locks.  It is safe to
// call on a transaction that never touched a key, and after Commit or Abort.
func (t *Txn) Abort() {
	if t.closed {
		return
	}
	gids := make([]tester.Tgid, 0, len(t.parts))
	for gid := range t.parts {
		gids = append(gids, gid)
	}
	slices.Sort(gids)

	for _, gid := range gids {
		if rck := t.grp(gid); rck != nil {
			rck.TxnAbort(t.id)
		}
	}
	t.close()
}

// grp returns a clerk for group gid, waiting for a reconfiguration to make the
// group reachable again.
func (t *Txn) grp(gid tester.Tgid) *shardgrp.Clerk {
	deadline := time.Now().Add(shardgrp.TxnLockBudget)
	for {
		if rck := t.ck.getRckByGid(gid); rck != nil {
			return rck
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(retryInterval)
	}
}

func (t *Txn) close() {
	t.closed = true
	t.reads = nil
	t.writes = nil
	t.keyGid = nil
	t.parts = nil
}
