package kvraft

import (
	"bytes"
	"log"
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

// fields must be exported so that labgob can encode them in snapshots
type KVValue struct {
	Value   string
	Version rpc.Tversion
}

type KVServer struct {
	me    int
	rsm   *rsm.RSM
	mu    sync.Mutex
	kvmap map[string]KVValue

	// Your definitions here.
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15

func (kv *KVServer) GetOp(args *rpc.GetArgs) (reply *rpc.GetReply) {
	reply = &rpc.GetReply{}
	kv.mu.Lock()

	defer kv.mu.Unlock()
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

func (kv *KVServer) DoOp(req any) any {
	// Your code here
	switch req := req.(type) {
	case rpc.GetArgs:
		return kv.GetOp(&req)
	case rpc.PutArgs:
		return kv.PutOp(&req)
	}
	return nil
}

func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	//log.Printf("1111111")
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if err := e.Encode(kv.kvmap); err != nil {
		log.Printf("%d: snapshot encode err %v", kv.me, err)
		return nil
	}
	return w.Bytes()
}

// Restore replaces the current state with the one in the snapshot.
func (kv *KVServer) Restore(data []byte) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.kvmap = make(map[string]KVValue)
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	m := make(map[string]KVValue)
	if err := d.Decode(&m); err != nil {
		log.Printf("%d: restore decode err %v", kv.me, err)
		return
	}
	kv.kvmap = m
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Use kv.rsm.Submit() to submit args
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*rpc.GetReply))
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Use kv.rsm.Submit() to submit args
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK || result == nil {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = *(result.(*rpc.PutReply))
}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})

	kv := &KVServer{me: me}
	kv.kvmap = make(map[string]KVValue)

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartKVServer(ends, Gid, srv, persister, tester.MaxRaftState)
}
