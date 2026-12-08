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
				return rpc.ErrWrongLeader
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
