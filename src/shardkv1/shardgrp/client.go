package shardgrp

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt   *tester.Clnt
	server []string
	mu     sync.Mutex
	choose int
	// You can  add to this struct.
}

const retryInterval = 10 * time.Millisecond

const (
	migrationAttemptTimeout = 250 * time.Millisecond
	migrationBudget         = 1 * time.Second
)

// Get/Put must also be able to give up: a kv client works from the
// configuration it read, and a concurrent reconfiguration may remove the
// group it is talking to.  Returning ErrWrongGroup after dataBudget lets the
// client re-read the configuration instead of blocking forever.

const (
	dataAttemptTimeout = 250 * time.Millisecond
	dataBudget         = 1 * time.Second
)

func (ck *Clerk) nextServer() {
	ck.mu.Lock()
	ck.choose = (ck.choose + 1) % len(ck.server)
	ck.mu.Unlock()
}

func (ck *Clerk) curServer() string {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	return ck.server[ck.choose]
}

func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	ck := &Clerk{clnt: clnt, server: servers}
	return ck
}

func (ck *Clerk) Leader() int {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	return ck.choose
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{Key: key}
	deadline := time.Now().Add(dataBudget)

	for {
		reply := rpc.GetReply{}
		ok := ck.callTimed(ck.curServer(), "KVServer.Get", &args, &reply, dataAttemptTimeout)
		if ok && reply.Err != rpc.ErrWrongLeader {
			return reply.Value, reply.Version, reply.Err
		}
		if time.Now().After(deadline) {
			return "", 0, rpc.ErrWrongGroup
		}

		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// Your code here
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	retried := false
	deadline := time.Now().Add(dataBudget)
	for {
		reply := rpc.PutReply{}
		ok := ck.callTimed(ck.curServer(), "KVServer.Put", &args, &reply, dataAttemptTimeout)
		if ok {
			switch reply.Err {
			case rpc.OK:
				return rpc.OK
			case rpc.ErrWrongLeader:
				retried = true
			case rpc.ErrVersion:
				if retried {
					return rpc.ErrMaybe
				}
				return rpc.ErrVersion
			default:
				return reply.Err
			}
		} else {

			retried = true
		}
		if time.Now().After(deadline) {

			return rpc.ErrWrongGroup
		}

		ck.nextServer()
		time.Sleep(retryInterval)
	}

}

func (ck *Clerk) callTimed(server, method string, args, reply any, timeout time.Duration) bool {
	done := make(chan bool, 1)
	go func() {
		done <- ck.clnt.Call(server, method, args, reply)
	}()
	select {
	case ok := <-done:
		return ok
	case <-time.After(timeout):
		return false
	}
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	// Your code here
	args := shardrpc.FreezeShardArgs{Shard: s, Num: num}
	deadline := time.Now().Add(migrationBudget)
	for {
		reply := shardrpc.FreezeShardReply{}
		ok := ck.callTimed(ck.curServer(), "KVServer.FreezeShard", &args, &reply, migrationAttemptTimeout)
		if ok {
			switch reply.Err {
			case rpc.OK:
				if reply.Num != num {
					return nil, rpc.ErrVersion
				}
				return reply.State, rpc.OK
			case rpc.ErrWrongLeader:
			default:
				return nil, reply.Err
			}
		}
		if time.Now().After(deadline) {
			return nil, rpc.ErrMaybe
		}
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	// Your code here
	args := shardrpc.InstallShardArgs{Shard: s, State: state, Num: num}
	deadline := time.Now().Add(migrationBudget)
	for {
		reply := shardrpc.InstallShardReply{}
		ok := ck.callTimed(ck.curServer(), "KVServer.InstallShard", &args, &reply, migrationAttemptTimeout)
		if ok {
			switch reply.Err {
			case rpc.OK:
				return rpc.OK
			case rpc.ErrWrongLeader:
			default:
				return reply.Err
			}
		}
		if time.Now().After(deadline) {
			return rpc.ErrMaybe
		}
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	// Your code here
	args := shardrpc.DeleteShardArgs{Shard: s, Num: num}
	deadline := time.Now().Add(migrationBudget)
	for {
		reply := shardrpc.DeleteShardReply{}
		ok := ck.callTimed(ck.curServer(), "KVServer.DeleteShard", &args, &reply, migrationAttemptTimeout)
		if ok {
			switch reply.Err {
			case rpc.OK:
				return rpc.OK
			case rpc.ErrWrongLeader:
				// this server is not the leader; try the next one instead of
				// failing, or a shard move could never finish when the leader
				// is not the first server of the group
			default:
				return reply.Err
			}
		}
		if time.Now().After(deadline) {
			return rpc.ErrMaybe
		}
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

// Transaction RPCs.
//
// Locking can take a while when the group that holds the shard is busy, but
// it must give up eventually so that the caller can abort and retry.  The
// prepare/commit/abort messages are different: they change replicated state
// for a transaction that already holds locks, so the coordinator keeps
// retrying until the group answers.

const (
	txnAttemptTimeout = 250 * time.Millisecond
	txnDecideBudget   = 20 * time.Second
)

// TxnLockBudget is how long a single lock request may be retried before the
// caller gives up on the transaction and starts over.
const TxnLockBudget = 3 * time.Second

// The transaction errors, re-exported so that callers of this package do not
// have to import shardrpc.
const (
	ErrTxnConflict = shardrpc.ErrTxnConflict
	ErrTxnAborted  = shardrpc.ErrTxnAborted
)

// TxnLock acquires key for txn and returns the value the key had when the lock
// was granted.  ErrTxnConflict means another transaction holds the key;
// ErrTxnAborted means this transaction already ended at the group.
func (ck *Clerk) TxnLock(txn shardrpc.TxnID, key string, write bool) (string, rpc.Tversion, rpc.Err) {
	args := shardrpc.TxnLockArgs{Txn: txn, Key: key, Write: write}
	deadline := time.Now().Add(TxnLockBudget)

	for {
		reply := shardrpc.TxnLockReply{}
		ok := ck.callTimed(ck.curServer(), "KVServer.TxnLock", &args, &reply, txnAttemptTimeout)
		if ok && reply.Err != rpc.ErrWrongLeader {
			return reply.Value, reply.Version, reply.Err
		}
		if time.Now().After(deadline) {
			return "", 0, rpc.ErrWrongGroup
		}
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

// TxnPrepare asks the group to vote on committing the writes of txn.  A
// repeated prepare with the same arguments is harmless.
func (ck *Clerk) TxnPrepare(txn shardrpc.TxnID, writes []shardrpc.TxnWrite) rpc.Err {
	args := shardrpc.TxnPrepareArgs{Txn: txn, Writes: writes}
	deadline := time.Now().Add(txnDecideBudget)

	for {
		reply := shardrpc.TxnPrepareReply{}
		ok := ck.callTimed(ck.curServer(), "KVServer.TxnPrepare", &args, &reply, txnAttemptTimeout)
		if ok {
			switch reply.Err {
			case rpc.OK:
				return rpc.OK
			case rpc.ErrWrongLeader:
			default:
				return reply.Err
			}
		}
		if time.Now().After(deadline) {
			return rpc.ErrMaybe
		}
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

// TxnCommit tells the group that the transaction committed.  The decision is
// final, so keep retrying until the group has applied it.
func (ck *Clerk) TxnCommit(txn shardrpc.TxnID) rpc.Err {
	args := shardrpc.TxnCommitArgs{Txn: txn}
	return ck.retryDecision(func(server string) rpc.Err {
		reply := shardrpc.TxnCommitReply{}
		if !ck.callTimed(server, "KVServer.TxnCommit", &args, &reply, txnAttemptTimeout) {
			return rpc.ErrWrongLeader
		}
		return reply.Err
	})
}

// TxnAbort tells the group to throw the transaction away and release its
// locks.  Locks must not leak, so keep retrying until the group answers.
func (ck *Clerk) TxnAbort(txn shardrpc.TxnID) rpc.Err {
	args := shardrpc.TxnAbortArgs{Txn: txn}
	return ck.retryDecision(func(server string) rpc.Err {
		reply := shardrpc.TxnAbortReply{}
		if !ck.callTimed(server, "KVServer.TxnAbort", &args, &reply, txnAttemptTimeout) {
			return rpc.ErrWrongLeader
		}
		return reply.Err
	})
}

// retryDecision repeats a final transaction decision on other servers until
// the group answers, or gives up with ErrMaybe when the budget runs out.
func (ck *Clerk) retryDecision(call func(server string) rpc.Err) rpc.Err {
	deadline := time.Now().Add(txnDecideBudget)
	for {
		switch err := call(ck.curServer()); err {
		case rpc.OK:
			return rpc.OK
		case rpc.ErrWrongLeader, rpc.ErrWrongGroup:
		default:
			return err
		}
		if time.Now().After(deadline) {
			return rpc.ErrMaybe
		}
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}
