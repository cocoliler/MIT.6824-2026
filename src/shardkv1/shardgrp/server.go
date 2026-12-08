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
	shardOwned  = iota 
	shardFrozen       
	shardGone         
)


type ShardMeta struct {
	Num    shardcfg.Tnum
	Status int
}

type KVServer struct {
	me    int
	rsm   *rsm.RSM
	gid   tester.Tgid
	mu    sync.Mutex
	kvmap map[string]KVValue
	meta  map[shardcfg.Tshid]ShardMeta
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
	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.kvmap = make(map[string]KVValue)
	kv.meta = make(map[shardcfg.Tshid]ShardMeta)
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	m := make(map[string]KVValue)
	meta := make(map[shardcfg.Tshid]ShardMeta)
	if err := d.Decode(&m); err != nil {
		log.Printf("%d: restore decode err %v", kv.me, err)
		return
	}
	if err := d.Decode(&meta); err != nil {
		log.Printf("%d: restore decode meta err %v", kv.me, err)
		return
	}
	kv.kvmap = m
	kv.meta = meta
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
	labgob.Register(rsm.Op{})

	kv := &KVServer{gid: gid, me: me}
	kv.kvmap = make(map[string]KVValue)
	kv.meta = make(map[shardcfg.Tshid]ShardMeta)

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)

	// Your code here

	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartServerShardGrp(ends, grp, srv, persister, tester.MaxRaftState)
}
