package shardkv

//
// client code to talk to a sharded key/value service.
//
// the client uses the shardctrler to query for the current
// configuration and find the assignment of shards (keys) to groups,
// and then talks to the group that holds the key's shard.
//

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/shardkv1/shardgrp"
	tester "6.5840/tester1"
)

// how long to wait before retrying after ErrWrongGroup or an unassigned shard
const retryInterval = 10 * time.Millisecond

type Clerk struct {
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler

	mu     sync.Mutex
	rcks   map[tester.Tgid]*shardgrp.Clerk
	cfgNum shardcfg.Tnum
}

func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	ck := &Clerk{
		clnt: clnt,
		sck:  sck,
	}
	ck.rcks = make(map[tester.Tgid]*shardgrp.Clerk)
	// You'll have to add code here.
	return ck
}

func (ck *Clerk) GetClerk(gid tester.Tgid) (*shardgrp.Clerk, bool) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	rck, ok := ck.rcks[gid]
	return rck, ok
}

func (ck *Clerk) getRck(share shardcfg.Tshid) (*shardgrp.Clerk, tester.Tgid) {
	cfg := ck.sck.Query()
	if cfg == nil {
		return nil, 0
	}
	gid, servers, ok := cfg.GidServers(share)
	if !ok || len(servers) == 0 {
		return nil, gid
	}
	return ck.cached(gid, servers, cfg.Num), gid
}

// getRckByGid returns a clerk for the servers of group gid, or nil if gid is
// not part of the current configuration.  A transaction uses it to reach the
// groups that hold its locks, which need not be the current owner of a shard
// only because the transaction re-read the configuration.
func (ck *Clerk) getRckByGid(gid tester.Tgid) *shardgrp.Clerk {
	cfg := ck.sck.Query()
	if cfg == nil {
		return nil
	}
	servers, ok := cfg.Groups[gid]
	if !ok || len(servers) == 0 {
		return nil
	}
	return ck.cached(gid, servers, cfg.Num)
}

// cached returns the clerk for (gid, servers) in configuration num, making a
// new one if the configuration changed.
func (ck *Clerk) cached(gid tester.Tgid, servers []string, num shardcfg.Tnum) *shardgrp.Clerk {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if ck.cfgNum != num {
		ck.cfgNum = num
		ck.rcks = make(map[tester.Tgid]*shardgrp.Clerk)
	}
	rck, exist := ck.rcks[gid]
	if !exist {
		rck = shardgrp.MakeClerk(ck.clnt, servers)
		ck.rcks[gid] = rck
	}
	return rck
}

// Get a key from a shardgrp.  You can use shardcfg.Key2Shard(key) to
// find the shard responsible for the key and ck.sck.Query() to read
// the current configuration and lookup the servers in the group
// responsible for key.  You can make a clerk for that group by
// calling shardgrp.MakeClerk(ck.clnt, servers).
//
// A key that a transaction has locked is not readable until the
// transaction ends, so Get waits and tries again (strict two-phase locking).
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	shared := shardcfg.Key2Shard(key)
	for {
		rck, _ := ck.getRck(shared)
		if rck == nil {
			time.Sleep(retryInterval)
			continue
		}
		s, ver, err := rck.Get(key)
		if err == rpc.ErrWrongGroup || err == shardgrp.ErrTxnConflict {
			time.Sleep(retryInterval)
			continue
		}
		return s, ver, err
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	shared := shardcfg.Key2Shard(key)
	for {
		rck, _ := ck.getRck(shared)
		if rck == nil {
			time.Sleep(retryInterval)
			continue
		}
		err := rck.Put(key, value, version)
		if err == rpc.ErrWrongGroup || err == shardgrp.ErrTxnConflict {
			time.Sleep(retryInterval)
			continue
		}
		return err
	}
}
