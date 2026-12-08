package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"time"

	kvsrv "6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	tester "6.5840/tester1"
)

const (
	cfgKey = "config"
	nextKey = "next"

	retryInterval = 10 * time.Millisecond
)

// ShardCtrler for the controller and kv clerk.
type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk

	killed int32 

	// Your data here.
}

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	// Your code here.
	return sck
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
//
// A controller stores the configuration it is installing under nextKey
// before it starts moving shards, and only makes it the current
// configuration (cfgKey) once every shard has reached its new group.
// So a stored next configuration with a larger number than the current
// one means some other controller died in the middle of a
// reconfiguration; finish that work here.
func (sck *ShardCtrler) InitController() {
	for {
		cur, ver, ok := sck.readConfig(cfgKey)
		if !ok {
			return
		}
		next, _, ok := sck.readConfig(nextKey)
		if !ok || next.Num <= cur.Num {
			return
		}
		if next.Num != cur.Num+1 {
			time.Sleep(retryInterval)
			continue
		}

		if !sck.moveShards(cur, next) {
			time.Sleep(retryInterval)
			continue
		}
		if sck.Put(cfgKey, next.String(), ver) != rpc.OK {
			time.Sleep(retryInterval)
			continue
		}
	}
}


func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	sck.Put(cfgKey, cfg.String(), 0)
	// Your code here
}


func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	// Your code here.
	for {
		cur, ver, ok := sck.readConfig(cfgKey)
		if !ok {
			time.Sleep(retryInterval)
			continue
		}
		if cur.Num >= new.Num {
			return
		}

		if !sck.storeNext(new) {
			return
		}

		if !sck.moveShards(cur, new) {

			time.Sleep(retryInterval)
			continue
		}


		switch sck.Put(cfgKey, new.String(), ver) {
		case rpc.OK:
			return
		case rpc.ErrVersion, rpc.ErrMaybe:

		}
		time.Sleep(retryInterval)
	}
}


func (sck *ShardCtrler) readConfig(key string) (*shardcfg.ShardConfig, rpc.Tversion, bool) {
	for {
		s, ver, err := sck.Get(key)
		switch err {
		case rpc.OK:
			return shardcfg.FromString(s), ver, true
		case rpc.ErrNoKey:
			return nil, 0, false
		}
		time.Sleep(retryInterval)
	}
}


func (sck *ShardCtrler) storeNext(cfg *shardcfg.ShardConfig) bool {
	val := cfg.String()
	for {
		s, ver, err := sck.Get(nextKey)
		switch err {
		case rpc.OK:
			old := shardcfg.FromString(s)
			if old.Num > cfg.Num {
				return false
			}
			if old.Num == cfg.Num {
				return s == val
			}
		case rpc.ErrNoKey:
			ver = 0
		default:
			time.Sleep(retryInterval)
			continue
		}

		switch sck.Put(nextKey, val, ver) {
		case rpc.OK:
			return true
		case rpc.ErrVersion, rpc.ErrMaybe:
			time.Sleep(retryInterval)
		}
		time.Sleep(retryInterval)
	}
}


func (sck *ShardCtrler) moveShards(cur, next *shardcfg.ShardConfig) bool {
	for i := 0; i < shardcfg.NShards; i++ {
		sh := shardcfg.Tshid(i)
		oldGid := cur.Shards[i]
		newGid := next.Shards[i]
		if oldGid == newGid {
			continue
		}

		var state []byte
		if oldGid != 0 {
			servers, ok := cur.Groups[oldGid]
			if !ok || len(servers) == 0 {
				continue
			}
			st, err := shardgrp.MakeClerk(sck.clnt, servers).FreezeShard(sh, next.Num)
			if err != rpc.OK {
				return false
			}
			state = st
		}

		if newGid != 0 {
			servers, ok := next.Groups[newGid]
			if !ok || len(servers) == 0 {
				return false
			}
			if err := shardgrp.MakeClerk(sck.clnt, servers).InstallShard(sh, state, next.Num); err != rpc.OK {
				return false
			}
		}

		if oldGid != 0 {
			servers := cur.Groups[oldGid]
			if err := shardgrp.MakeClerk(sck.clnt, servers).DeleteShard(sh, next.Num); err != rpc.OK {
				return false
			}
		}
	}
	return true
}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	s, _, err := sck.Get(cfgKey)
	if err == rpc.OK {
		return shardcfg.FromString(s)
	}
	return nil
	// Your code here.
}
