package shardgrp

import (
	"bytes"
	"log"
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

const (
	ENVKEY = "65840ENV"
)

type KVValue struct {
	Value   string
	Version rpc.Tversion
}

const (
	shardOwned = iota
	shardFrozen
	shardGone
)

type ShardMeta struct {
	Num    shardcfg.Tnum
	Status int
}

// TxnLock is the set of transactions holding one key: either a single
// transaction holds the key for writing, or several hold it for reading.  A
// transaction may upgrade its own read lock to a write lock.
type TxnLock struct {
	Writer  shardrpc.TxnID   // 0 when nobody holds a write lock
	Readers []shardrpc.TxnID // transactions holding a read lock
}

// holds reports whether txn is part of l.
func (l TxnLock) holds(txn shardrpc.TxnID) bool {
	if l.Writer == txn {
		return true
	}
	for _, r := range l.Readers {
		if r == txn {
			return true
		}
	}
	return false
}

type KVServer struct {
	me    int
	rsm   *rsm.RSM
	gid   tester.Tgid
	mu    sync.Mutex
	kvmap map[string]KVValue
	meta  map[shardcfg.Tshid]ShardMeta

	// Transaction state.  It lives in the replicated state machine, so locks
	// and prepared transactions survive leader changes.
	locks    map[string]TxnLock                     // key -> transactions holding it
	prepared map[shardrpc.TxnID][]shardrpc.TxnWrite // prepared writes, waiting for the decision
	finished map[shardrpc.TxnID]bool                // transactions that already committed or aborted here
	// finished is never pruned (a transaction id is never reused), which is
	// fine for a lab but would need a time-based garbage collector in a
	// system that runs for a long time.
	// Your code here
}

func (kv *KVServer) GetOp(args *rpc.GetArgs) (reply *rpc.GetReply) {
	reply = &rpc.GetReply{}
	kv.mu.Lock()

	defer kv.mu.Unlock()
	if !kv.owns(shardcfg.Key2Shard(args.Key)) {
		reply.Err = rpc.ErrWrongGroup
		return reply
	}
	if _, locked := kv.locks[args.Key]; locked {
		// a transaction is using the key; the client retries until it is
		// unlocked (strict two-phase locking)
		reply.Err = shardrpc.ErrTxnConflict
		return reply
	}
	if val, ok := kv.kvmap[args.Key]; ok {
		reply.Value = val.Value
		reply.Version = val.Version
		reply.Err = rpc.OK
	} else {
		reply.Err = rpc.ErrNoKey
	}
	return reply
}

func (kv *KVServer) PutOp(args *rpc.PutArgs) (reply *rpc.PutReply) {
	reply = &rpc.PutReply{}
	kv.mu.Lock()

	defer kv.mu.Unlock()
	if !kv.owns(shardcfg.Key2Shard(args.Key)) {
		reply.Err = rpc.ErrWrongGroup
		return reply
	}
	if _, locked := kv.locks[args.Key]; locked {
		// a transaction is using the key; the client retries until it is
		// unlocked (strict two-phase locking)
		reply.Err = shardrpc.ErrTxnConflict
		return reply
	}
	val, ok := kv.kvmap[args.Key]
	if !ok {
		if args.Version == 0 {
			kv.kvmap[args.Key] = KVValue{Value: args.Value, Version: 1}
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrNoKey
		}
	} else {
		if args.Version == val.Version {
			kv.kvmap[args.Key] = KVValue{Value: args.Value, Version: args.Version + 1}
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrVersion
		}
	}
	return reply
}

func (kv *KVServer) owns(sh shardcfg.Tshid) bool {
	m, ok := kv.meta[sh]
	return !ok || m.Status == shardOwned
}

func (kv *KVServer) shardMeta(sh shardcfg.Tshid) ShardMeta {
	if m, ok := kv.meta[sh]; ok {
		return m
	}
	return ShardMeta{Num: 0, Status: shardOwned}
}

func (kv *KVServer) dropShard(sh shardcfg.Tshid) {
	for k := range kv.kvmap {
		if shardcfg.Key2Shard(k) == sh {
			delete(kv.kvmap, k)
		}
	}
}

func (kv *KVServer) encodeShard(sh shardcfg.Tshid) []byte {
	m := make(map[string]KVValue)
	for k, v := range kv.kvmap {
		if shardcfg.Key2Shard(k) == sh {
			m[k] = v
		}
	}
	w := new(bytes.Buffer)
	if err := labgob.NewEncoder(w).Encode(m); err != nil {
		log.Printf("%d: encode shard %d err %v", kv.me, sh, err)
		return nil
	}
	return w.Bytes()
}

func decodeShard(data []byte) map[string]KVValue {
	m := make(map[string]KVValue)
	if len(data) == 0 {
		return m
	}
	if err := labgob.NewDecoder(bytes.NewBuffer(data)).Decode(&m); err != nil {
		log.Printf("decode shard err %v", err)
		return make(map[string]KVValue)
	}
	return m
}

func (kv *KVServer) FreezeShardOp(args *shardrpc.FreezeShardArgs) *shardrpc.FreezeShardReply {
	reply := &shardrpc.FreezeShardReply{}
	kv.mu.Lock()
	defer kv.mu.Unlock()

	meta := kv.shardMeta(args.Shard)
	if meta.Num > args.Num {
		reply.Num = meta.Num
		reply.Err = rpc.OK
		return reply
	}
	if meta.Num == args.Num {
		switch meta.Status {
		case shardFrozen:
			reply.State = kv.encodeShard(args.Shard)
			reply.Num = meta.Num
			reply.Err = rpc.OK
			return reply
		case shardGone:
			reply.Num = meta.Num
			reply.Err = rpc.OK
			return reply
		}
	}
	if meta.Status == shardGone {
		reply.Num = meta.Num
		reply.Err = rpc.OK
		return reply
	}
	if kv.shardLocked(args.Shard) {
		// A transaction is still using this shard.  Freezing it now would
		// move the data out from under the transaction, so the controller has
		// to wait and retry until the transaction ends.
		reply.Num = meta.Num
		reply.Err = shardrpc.ErrTxnConflict
		return reply
	}

	kv.meta[args.Shard] = ShardMeta{Num: args.Num, Status: shardFrozen}
	reply.State = kv.encodeShard(args.Shard)
	reply.Num = args.Num
	reply.Err = rpc.OK
	return reply
}

func (kv *KVServer) InstallShardOp(args *shardrpc.InstallShardArgs) *shardrpc.InstallShardReply {
	reply := &shardrpc.InstallShardReply{}
	kv.mu.Lock()
	defer kv.mu.Unlock()

	meta := kv.shardMeta(args.Shard)
	if meta.Num > args.Num {
		reply.Err = rpc.OK
		return reply
	}
	if meta.Num == args.Num && meta.Status == shardOwned {
		reply.Err = rpc.OK
		return reply
	}

	kv.dropShard(args.Shard)
	for k, v := range decodeShard(args.State) {
		kv.kvmap[k] = v
	}
	kv.meta[args.Shard] = ShardMeta{Num: args.Num, Status: shardOwned}
	reply.Err = rpc.OK
	return reply
}

func (kv *KVServer) DeleteShardOp(args *shardrpc.DeleteShardArgs) *shardrpc.DeleteShardReply {
	reply := &shardrpc.DeleteShardReply{}
	kv.mu.Lock()
	defer kv.mu.Unlock()

	meta := kv.shardMeta(args.Shard)
	if meta.Num > args.Num {
		reply.Err = rpc.OK
		return reply
	}
	if meta.Num == args.Num && meta.Status == shardGone {
		reply.Err = rpc.OK
		return reply
	}

	kv.dropShard(args.Shard)
	kv.meta[args.Shard] = ShardMeta{Num: args.Num, Status: shardGone}
	reply.Err = rpc.OK
	return reply
}

// shardLocked reports whether a transaction holds a lock on any key of sh.
// caller must hold kv.mu.
func (kv *KVServer) shardLocked(sh shardcfg.Tshid) bool {
	for k := range kv.locks {
		if shardcfg.Key2Shard(k) == sh {
			return true
		}
	}
	return false
}

// releaseLocks drops every lock and prepared record of one transaction.
// caller must hold kv.mu.
func (kv *KVServer) releaseLocks(txn shardrpc.TxnID) {
	for k, l := range kv.locks {
		if l.Writer == txn {
			l.Writer = 0
		}
		readers := l.Readers[:0]
		for _, r := range l.Readers {
			if r != txn {
				readers = append(readers, r)
			}
		}
		l.Readers = readers
		if l.Writer == 0 && len(l.Readers) == 0 {
			delete(kv.locks, k)
		} else {
			kv.locks[k] = l
		}
	}
	delete(kv.prepared, txn)
}

// TxnLockOp implements the first phase of two-phase locking.  A key may be
// read by several transactions or written by one, but not both; a conflicting
// request is refused instead of waiting, which makes deadlocks impossible
// (no-wait 2PL) and lets the client retry the transaction.
func (kv *KVServer) TxnLockOp(args *shardrpc.TxnLockArgs) *shardrpc.TxnLockReply {
	reply := &shardrpc.TxnLockReply{}
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.finished[args.Txn] {
		// this transaction already ended here, so a lock request that was
		// delayed in the network must not be granted after the decision
		reply.Err = shardrpc.ErrTxnAborted
		return reply
	}
	if !kv.owns(shardcfg.Key2Shard(args.Key)) {
		// the shard moved away; the clerk re-reads the configuration
		reply.Err = rpc.ErrWrongGroup
		return reply
	}

	l := kv.locks[args.Key]
	if l.Writer != 0 && l.Writer != args.Txn {
		reply.Err = shardrpc.ErrTxnConflict
		return reply
	}
	if args.Write {
		for _, r := range l.Readers {
			if r != args.Txn {
				// somebody else is reading the key, so this transaction
				// cannot be the one that writes it
				reply.Err = shardrpc.ErrTxnConflict
				return reply
			}
		}
		// take the write lock, dropping our own read lock if we had one
		l.Writer = args.Txn
		readers := l.Readers[:0]
		for _, r := range l.Readers {
			if r != args.Txn {
				readers = append(readers, r)
			}
		}
		l.Readers = readers
	} else if !l.holds(args.Txn) {
		l.Readers = append(l.Readers, args.Txn)
	}
	kv.locks[args.Key] = l

	if val, ok := kv.kvmap[args.Key]; ok {
		reply.Value = val.Value
		reply.Version = val.Version
	}
	reply.Err = rpc.OK
	return reply
}

// TxnPrepareOp is the first phase of two-phase commit: the participant stores
// the writes durably and votes yes.  It votes no if it has already ended this
// transaction or does not hold all the write locks.
func (kv *KVServer) TxnPrepareOp(args *shardrpc.TxnPrepareArgs) *shardrpc.TxnPrepareReply {
	reply := &shardrpc.TxnPrepareReply{}
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.finished[args.Txn] {
		reply.Err = shardrpc.ErrTxnAborted
		return reply
	}
	for _, w := range args.Writes {
		l, ok := kv.locks[w.Key]
		if !ok || l.Writer != args.Txn {
			// we do not hold every write lock, so we cannot promise to commit
			kv.finished[args.Txn] = true
			kv.releaseLocks(args.Txn)
			reply.Err = shardrpc.ErrTxnAborted
			return reply
		}
	}
	writes := make([]shardrpc.TxnWrite, len(args.Writes))
	copy(writes, args.Writes)
	kv.prepared[args.Txn] = writes
	reply.Err = rpc.OK
	return reply
}

// TxnCommitOp is the second phase: apply the prepared writes and release the
// locks.  A repeated commit finds nothing prepared and is a no-op, so a
// coordinator that retries because a reply was lost still commits once.
func (kv *KVServer) TxnCommitOp(args *shardrpc.TxnCommitArgs) *shardrpc.TxnCommitReply {
	reply := &shardrpc.TxnCommitReply{}
	kv.mu.Lock()
	defer kv.mu.Unlock()

	writes, prepared := kv.prepared[args.Txn]
	if !prepared && !kv.finished[args.Txn] {
		// we never voted yes for this transaction, so committing it here
		// would apply writes that were not durably promised
		reply.Err = shardrpc.ErrTxnAborted
		return reply
	}
	for _, w := range writes {
		if old, ok := kv.kvmap[w.Key]; ok {
			kv.kvmap[w.Key] = KVValue{Value: w.Value, Version: old.Version + 1}
		} else {
			kv.kvmap[w.Key] = KVValue{Value: w.Value, Version: 1}
		}
	}
	kv.releaseLocks(args.Txn)
	kv.finished[args.Txn] = true
	reply.Err = rpc.OK
	return reply
}

// TxnAbortOp discards the prepared writes and releases the locks.  Remembering
// that the transaction ended here means a late lock or prepare cannot revive
// it.
func (kv *KVServer) TxnAbortOp(args *shardrpc.TxnAbortArgs) *shardrpc.TxnAbortReply {
	reply := &shardrpc.TxnAbortReply{}
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.releaseLocks(args.Txn)
	kv.finished[args.Txn] = true
	reply.Err = rpc.OK
	return reply
}

func (kv *KVServer) DoOp(req any) any {
	// Your code here
	switch req := req.(type) {
	case rpc.GetArgs:
		return kv.GetOp(&req)
	case rpc.PutArgs:
		return kv.PutOp(&req)
	case shardrpc.FreezeShardArgs:
		return kv.FreezeShardOp(&req)
	case shardrpc.InstallShardArgs:
		return kv.InstallShardOp(&req)
	case shardrpc.DeleteShardArgs:
		return kv.DeleteShardOp(&req)
	case shardrpc.TxnLockArgs:
		return kv.TxnLockOp(&req)
	case shardrpc.TxnPrepareArgs:
		return kv.TxnPrepareOp(&req)
	case shardrpc.TxnCommitArgs:
		return kv.TxnCommitOp(&req)
	case shardrpc.TxnAbortArgs:
		return kv.TxnAbortOp(&req)
	}
	return nil
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()

	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if err := e.Encode(kv.kvmap); err != nil {
		log.Printf("%d: snapshot encode err %v", kv.me, err)
		return nil
	}
	if err := e.Encode(kv.meta); err != nil {
		log.Printf("%d: snapshot encode meta err %v", kv.me, err)
		return nil
	}
	if err := e.Encode(kv.locks); err != nil {
		log.Printf("%d: snapshot encode locks err %v", kv.me, err)
		return nil
	}
	if err := e.Encode(kv.prepared); err != nil {
		log.Printf("%d: snapshot encode prepared err %v", kv.me, err)
		return nil
	}
	if err := e.Encode(kv.finished); err != nil {
		log.Printf("%d: snapshot encode finished err %v", kv.me, err)
		return nil
	}
	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.kvmap = make(map[string]KVValue)
	kv.meta = make(map[shardcfg.Tshid]ShardMeta)
	kv.locks = make(map[string]TxnLock)
	kv.prepared = make(map[shardrpc.TxnID][]shardrpc.TxnWrite)
	kv.finished = make(map[shardrpc.TxnID]bool)
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	m := make(map[string]KVValue)
	meta := make(map[shardcfg.Tshid]ShardMeta)
	locks := make(map[string]TxnLock)
	prepared := make(map[shardrpc.TxnID][]shardrpc.TxnWrite)
	finished := make(map[shardrpc.TxnID]bool)
	if err := d.Decode(&m); err != nil {
		log.Printf("%d: restore decode err %v", kv.me, err)
		return
	}
	if err := d.Decode(&meta); err != nil {
		log.Printf("%d: restore decode meta err %v", kv.me, err)
		return
	}
	if err := d.Decode(&locks); err != nil {
		log.Printf("%d: restore decode locks err %v", kv.me, err)
		return
	}
	if err := d.Decode(&prepared); err != nil {
		log.Printf("%d: restore decode prepared err %v", kv.me, err)
		return
	}
	if err := d.Decode(&finished); err != nil {
		log.Printf("%d: restore decode finished err %v", kv.me, err)
		return
	}
	kv.kvmap = m
	kv.meta = meta
	kv.locks = locks
	kv.prepared = prepared
	kv.finished = finished
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here
	// Use kv.rsm.Submit() to submit args
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*rpc.GetReply))
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*rpc.PutReply))
}

// Freeze the specified shard (i.e., reject future Get/Puts for this
// shard) and return the key/values stored in that shard.
func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	// Your code here
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*shardrpc.FreezeShardReply))
}

// Install the supplied state for the specified shard.
func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	// Your code here
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*shardrpc.InstallShardReply))
}

// Delete the specified shard.
func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	// Your code here
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*shardrpc.DeleteShardReply))
}

// Lock one key for a transaction (phase one of two-phase locking).  The RPC
// goes through the replicated state machine like every other operation, so a
// lock is not lost when the leader changes.
func (kv *KVServer) TxnLock(args *shardrpc.TxnLockArgs, reply *shardrpc.TxnLockReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*shardrpc.TxnLockReply))
}

// Vote yes (and remember the writes) for a transaction.
func (kv *KVServer) TxnPrepare(args *shardrpc.TxnPrepareArgs, reply *shardrpc.TxnPrepareReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*shardrpc.TxnPrepareReply))
}

// Apply the writes of a prepared transaction and release its locks.
func (kv *KVServer) TxnCommit(args *shardrpc.TxnCommitArgs, reply *shardrpc.TxnCommitReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*shardrpc.TxnCommitReply))
}

// Discard a transaction and release its locks.
func (kv *KVServer) TxnAbort(args *shardrpc.TxnAbortArgs, reply *shardrpc.TxnAbortReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*shardrpc.TxnAbortReply))
}

// StartShardServerGrp starts a server for shardgrp `gid`.
//
// StartShardServerGrp() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(shardrpc.TxnLockArgs{})
	labgob.Register(shardrpc.TxnPrepareArgs{})
	labgob.Register(shardrpc.TxnCommitArgs{})
	labgob.Register(shardrpc.TxnAbortArgs{})
	labgob.Register(rsm.Op{})

	kv := &KVServer{gid: gid, me: me}
	kv.kvmap = make(map[string]KVValue)
	kv.meta = make(map[shardcfg.Tshid]ShardMeta)
	kv.locks = make(map[string]TxnLock)
	kv.prepared = make(map[shardrpc.TxnID][]shardrpc.TxnWrite)
	kv.finished = make(map[shardrpc.TxnID]bool)

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)

	// Your code here

	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartServerShardGrp(ends, grp, srv, persister, tester.MaxRaftState)
}
