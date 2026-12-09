package shardkv

//
// Tests for transactions (lab 5 extension).
//
// The transaction API is documented in txn.go: Clerk.Begin starts a
// transaction, Txn.Get/Txn.Put work on any number of shards, and Txn.Commit
// makes all the writes visible at once or none of them.
//

import (
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	tester "6.5840/tester1"
)

// txnClerk makes a clerk that can start transactions.
func (ts *Test) txnClerk() (*kvtest.TestClerk, *Clerk) {
	tck := ts.MakeClerk().(*kvtest.TestClerk)
	return tck, tck.IKVClerk.(*Clerk)
}

// setupShardedKV starts a service with shardcfg.Gid1 and joins extra more
// groups, so that the shards of the configuration live in several groups.
func (ts *Test) setupShardedKV(extra int) *shardcfg.ShardConfig {
	ts.setupKVService()
	if extra > 0 {
		ts.joinGroups(ts.ShardCtrler(), ts.groups(extra))
	}
	cfg := ts.ShardCtrler().Query()
	if len(cfg.Groups) != extra+1 {
		ts.t.Fatalf("expected %d groups, got %d", extra+1, len(cfg.Groups))
	}
	return cfg
}

// keysPerGroup picks per distinct keys for every group of cfg, which lets a
// test spread one transaction over several shards in several groups.
func keysPerGroup(cfg *shardcfg.ShardConfig, per int) map[tester.Tgid][]string {
	m := make(map[tester.Tgid][]string)
	for i := 0; i < 100000 && len(m) < len(cfg.Groups); i++ {
		k := fmt.Sprintf("txn-key-%d", i)
		gid := cfg.Shards[shardcfg.Key2Shard(k)]
		if gid == 0 || len(m[gid]) >= per {
			continue
		}
		m[gid] = append(m[gid], k)
	}
	return m
}

// allKeys returns the keys of a keysPerGroup result in a stable order.
func allKeys(m map[tester.Tgid][]string) []string {
	gids := make([]tester.Tgid, 0, len(m))
	for gid := range m {
		gids = append(gids, gid)
	}
	slices.Sort(gids)
	var keys []string
	for _, gid := range gids {
		keys = append(keys, m[gid]...)
	}
	return keys
}

// retryTxn runs fn in a transaction and starts over whenever the transaction
// is aborted, which is what a real application does with no-wait locking.
func retryTxn(ck *Clerk, fn func(*Txn) rpc.Err) rpc.Err {
	var err rpc.Err = rpc.OK
	for i := 0; i < 2000; i++ {
		tx := ck.Begin()
		err = fn(tx)
		if err == rpc.OK {
			err = tx.Commit()
		}
		if err == rpc.OK {
			return rpc.OK
		}
		tx.Abort()
		time.Sleep(time.Millisecond)
	}
	return err
}

// One transaction writing keys in several groups must make all of them
// visible at once, and a plain reader must not see a partially applied
// transaction.
func TestTxnMultiShardCommit5D(t *testing.T) {
	ts := MakeTest(t, "Test (5D): transaction commits across shards ...", true)
	defer ts.Cleanup()

	cfg := ts.setupShardedKV(2)
	ck := ts.MakeClerk()
	_, txc := ts.txnClerk()

	keys := allKeys(keysPerGroup(cfg, 1))
	if len(keys) < 3 {
		ts.t.Fatalf("need keys in 3 groups, got %d (%v)", len(keys), keys)
	}
	k1, k2, k3 := keys[0], keys[1], keys[2]
	for _, k := range keys {
		if err := ck.Put(k, "v0", 0); err != rpc.OK {
			ts.t.Fatalf("Put(%s) failed: %v", k, err)
		}
	}

	tx := txc.Begin()
	if err := tx.Put(k1, "v1"); err != rpc.OK {
		ts.t.Fatalf("Txn Put(%s) failed: %v", k1, err)
	}
	if err := tx.Put(k2, "v1"); err != rpc.OK {
		ts.t.Fatalf("Txn Put(%s) failed: %v", k2, err)
	}
	if v, err := tx.Get(k3); err != rpc.OK || v != "v0" {
		ts.t.Fatalf("Txn Get(%s) = %q, %v; want v0", k3, v, err)
	}
	if v, err := tx.Get(k1); err != rpc.OK || v != "v1" {
		ts.t.Fatalf("Txn Get(%s) = %q, %v; want the buffered write v1", k1, v, err)
	}

	// A non-transactional Get of a locked key has to wait for the commit, so
	// it can never observe the transaction half done.
	read := make(chan string, 1)
	go func() {
		v, _, _ := ck.Get(k1)
		read <- v
	}()
	select {
	case v := <-read:
		ts.t.Fatalf("read %q while the transaction held the key", v)
	case <-time.After(500 * time.Millisecond):
	}

	if err := tx.Commit(); err != rpc.OK {
		ts.t.Fatalf("Commit failed: %v", err)
	}

	select {
	case v := <-read:
		if v != "v1" {
			ts.t.Fatalf("reader saw %q after the commit; want v1", v)
		}
	case <-time.After(10 * time.Second):
		ts.t.Fatalf("reader did not return after the commit")
	}

	ts.CheckGet(ck, k1, "v1", 2)
	ts.CheckGet(ck, k2, "v1", 2)
	ts.CheckGet(ck, k3, "v0", 1)

	if !tx.Closed() {
		ts.t.Fatalf("committed transaction is not closed")
	}
	if err := tx.Commit(); err != ErrTxnClosed {
		ts.t.Fatalf("second Commit returned %v, want %v", err, ErrTxnClosed)
	}
}

// Aborting a transaction must leave every key untouched and release the
// locks it took.
func TestTxnAbort5D(t *testing.T) {
	ts := MakeTest(t, "Test (5D): abort leaves no trace ...", true)
	defer ts.Cleanup()

	cfg := ts.setupShardedKV(2)
	ck := ts.MakeClerk()
	_, txc := ts.txnClerk()

	keys := allKeys(keysPerGroup(cfg, 1))
	if len(keys) < 2 {
		ts.t.Fatalf("need keys in 2 groups, got %d", len(keys))
	}
	k1, k2 := keys[0], keys[1]
	for _, k := range keys {
		if err := ck.Put(k, "keep", 0); err != rpc.OK {
			ts.t.Fatalf("Put(%s) failed: %v", k, err)
		}
	}

	tx := txc.Begin()
	if err := tx.Put(k1, "gone"); err != rpc.OK {
		ts.t.Fatalf("Txn Put(%s) failed: %v", k1, err)
	}
	if err := tx.Put(k2, "gone"); err != rpc.OK {
		ts.t.Fatalf("Txn Put(%s) failed: %v", k2, err)
	}
	tx.Abort()

	ts.CheckGet(ck, k1, "keep", 1)
	ts.CheckGet(ck, k2, "keep", 1)

	// Both locks are free again, so a version-checked Put goes through.
	if err := ck.Put(k1, "next", 1); err != rpc.OK {
		ts.t.Fatalf("Put(%s) after abort failed: %v", k1, err)
	}
	ts.CheckGet(ck, k1, "next", 2)

	if err := tx.Put(k2, "late"); err != ErrTxnClosed {
		ts.t.Fatalf("Put on an aborted transaction returned %v, want %v", err, ErrTxnClosed)
	}
}

// Two open transactions cannot both hold the same key.  The second one is
// refused, and refusing it must not disturb the first one.
func TestTxnConflict5D(t *testing.T) {
	ts := MakeTest(t, "Test (5D): conflicting transactions ...", true)
	defer ts.Cleanup()

	ts.setupKVService()
	ck := ts.MakeClerk()
	_, txc := ts.txnClerk()

	const k = "txn-conflict-key"
	if err := ck.Put(k, "v0", 0); err != rpc.OK {
		ts.t.Fatalf("Put(%s) failed: %v", k, err)
	}

	t1 := txc.Begin()
	if err := t1.Put(k, "t1"); err != rpc.OK {
		ts.t.Fatalf("t1 Put(%s) failed: %v", k, err)
	}

	// A write lock is exclusive, for readers as well as for writers.
	t2 := txc.Begin()
	if err := t2.Put(k, "t2"); err != ErrTxnConflict {
		ts.t.Fatalf("t2 Put(%s) returned %v, want %v", k, err, ErrTxnConflict)
	}
	if !t2.Closed() {
		ts.t.Fatalf("t2 is not closed after the conflict")
	}
	t3 := txc.Begin()
	if _, err := t3.Get(k); err != ErrTxnConflict {
		ts.t.Fatalf("t3 Get(%s) returned %v, want %v", k, err, ErrTxnConflict)
	}

	// t1 still holds the key and still commits.
	if err := t1.Commit(); err != rpc.OK {
		ts.t.Fatalf("t1 Commit failed: %v", err)
	}
	ts.CheckGet(ck, k, "t1", 2)

	// Read locks are shared: several transactions can read a key at once ...
	t4 := txc.Begin()
	if v, err := t4.Get(k); err != rpc.OK || v != "t1" {
		ts.t.Fatalf("t4 Get(%s) = %q, %v; want t1", k, v, err)
	}
	t5 := txc.Begin()
	if v, err := t5.Get(k); err != rpc.OK || v != "t1" {
		ts.t.Fatalf("t5 Get(%s) = %q, %v; want t1", k, v, err)
	}
	// ... but a transaction cannot upgrade its read lock to a write lock
	// while another transaction is reading the key.  Refusing the upgrade
	// instead of waiting is what makes the locking deadlock free.
	t6 := txc.Begin()
	if _, err := t6.Get(k); err != rpc.OK {
		ts.t.Fatalf("t6 Get(%s) failed: %v", k, err)
	}
	if err := t6.Put(k, "t6"); err != ErrTxnConflict {
		ts.t.Fatalf("t6 Put(%s) returned %v, want %v", k, err, ErrTxnConflict)
	}
	t4.Abort()
	t5.Abort()

	// No lock is left behind.
	if err := ck.Put(k, "plain", 2); err != rpc.OK {
		ts.t.Fatalf("plain Put(%s) after the aborts failed: %v", k, err)
	}
	ts.CheckGet(ck, k, "plain", 3)
}

// Concurrent transactions that move money between keys must preserve the sum
// of all keys, and a transaction that reads every key must always observe the
// sum, never a transfer that is half applied.
func TestTxnSerializable5D(t *testing.T) {
	const (
		NCLNT  = 4
		NITER  = 10
		START  = 100
		CHECKS = 10
	)

	ts := MakeTest(t, "Test (5D): concurrent transactions are serializable ...", true)
	defer ts.Cleanup()

	cfg := ts.setupShardedKV(2)
	ck := ts.MakeClerk()
	keys := allKeys(keysPerGroup(cfg, 2))
	total := START * len(keys)
	for _, k := range keys {
		if err := ck.Put(k, strconv.Itoa(START), 0); err != rpc.OK {
			ts.t.Fatalf("Put(%s) failed: %v", k, err)
		}
	}

	var wg sync.WaitGroup
	fails := make(chan string, 4*NCLNT)
	for i := 0; i < NCLNT; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, tc := ts.txnClerk()
			for it := 0; it < NITER; it++ {
				from := keys[rand.Intn(len(keys))]
				to := keys[rand.Intn(len(keys))]
				if from == to {
					continue
				}
				err := retryTxn(tc, func(tx *Txn) rpc.Err {
					vf, err := tx.Get(from)
					if err != rpc.OK {
						return err
					}
					vt, err := tx.Get(to)
					if err != rpc.OK {
						return err
					}
					nf, _ := strconv.Atoi(vf)
					nt, _ := strconv.Atoi(vt)
					if nf == 0 {
						// nothing to move
						return rpc.OK
					}
					if err := tx.Put(from, strconv.Itoa(nf-1)); err != rpc.OK {
						return err
					}
					if err := tx.Put(to, strconv.Itoa(nt+1)); err != rpc.OK {
						return err
					}
					return rpc.OK
				})
				if err != rpc.OK {
					fails <- fmt.Sprintf("client %d: transfer failed: %v", id, err)
					return
				}
			}
		}(i)
	}

	// A reader transaction that takes read locks on every key sees one
	// consistent snapshot, because the writers cannot commit while it runs.
	_, chk := ts.txnClerk()
	for i := 0; i < CHECKS; i++ {
		sum := 0
		err := retryTxn(chk, func(tx *Txn) rpc.Err {
			sum = 0
			for _, k := range keys {
				v, err := tx.Get(k)
				if err != rpc.OK {
					return err
				}
				n, e := strconv.Atoi(v)
				if e != nil {
					return rpc.ErrVersion
				}
				sum += n
			}
			return rpc.OK
		})
		if err != rpc.OK {
			ts.t.Fatalf("reader transaction failed: %v", err)
		}
		if sum != total {
			ts.t.Fatalf("reader saw %d, want %d: a transfer was not atomic", sum, total)
		}
		time.Sleep(5 * time.Millisecond)
	}

	wg.Wait()
	close(fails)
	for msg := range fails {
		ts.t.Fatalf("%s", msg)
	}

	sum := 0
	for _, k := range keys {
		v, _, err := ck.Get(k)
		if err != rpc.OK {
			ts.t.Fatalf("Get(%s) failed: %v", k, err)
		}
		n, _ := strconv.Atoi(v)
		sum += n
	}
	if sum != total {
		ts.t.Fatalf("final sum is %d, want %d: money was created or lost", sum, total)
	}
}

// Locks and prepared writes live in the replicated state machine, so a
// transaction survives the failure of the leader of a group it locked.
func TestTxnLeaderChange5D(t *testing.T) {
	ts := MakeTest(t, "Test (5D): transaction survives a leader change ...", true)
	defer ts.Cleanup()

	ts.setupKVService()
	ck := ts.MakeClerk()
	tck, txc := ts.txnClerk()

	const k = "txn-crash-key"
	if err := ck.Put(k, "v0", 0); err != rpc.OK {
		ts.t.Fatalf("Put(%s) failed: %v", k, err)
	}

	tx := txc.Begin()
	if err := tx.Put(k, "v1"); err != rpc.OK {
		ts.t.Fatalf("Txn Put(%s) failed: %v", k, err)
	}

	gid := ts.ShardCtrler().Query().Shards[shardcfg.Key2Shard(k)]
	ts.shutdownLeader(tck, gid)

	if err := tx.Commit(); err != rpc.OK {
		ts.t.Fatalf("Commit after the leader change failed: %v", err)
	}
	ts.CheckGet(ck, k, "v1", 2)
}

// A reconfiguration must not move a shard that a transaction is using: the
// controller cannot freeze such a shard, so the new configuration waits until
// the transaction finishes.
func TestTxnBlocksReconfig5D(t *testing.T) {
	ts := MakeTest(t, "Test (5D): reconfiguration waits for a transaction ...", true)
	defer ts.Cleanup()

	ts.setupKVService()
	ck := ts.MakeClerk()
	sck := ts.ShardCtrler()
	cfg := sck.Query()

	// Build the join here, so that the goroutine only talks to the controller.
	gid := ts.newGid()
	args := []string{fmt.Sprintf("--max-raft-state=%d", ts.maxraftstate)}
	ts.Config.MakeGroupStart("shardgrp1d", args, gid, NSRV)
	newcfg := cfg.Copy()
	if !newcfg.JoinBalance(map[tester.Tgid][]string{gid: ts.Group(gid).SrvNames()}) {
		ts.t.Fatalf("group %d is already a member", gid)
	}

	// Find a key whose shard the join has to move to the new group: only such
	// a shard makes the controller wait for the transaction.
	k := ""
	for i := 0; i < 100000 && k == ""; i++ {
		cand := fmt.Sprintf("txn-reconfig-key-%d", i)
		sh := shardcfg.Key2Shard(cand)
		if cfg.Shards[sh] != newcfg.Shards[sh] && cfg.Shards[sh] != 0 {
			k = cand
		}
	}
	if k == "" {
		ts.t.Fatalf("no key moves from %v to %v", cfg.Shards, newcfg.Shards)
	}
	if err := ck.Put(k, "v0", 0); err != rpc.OK {
		ts.t.Fatalf("Put(%s) failed: %v", k, err)
	}

	_, txc := ts.txnClerk()
	tx := txc.Begin()
	if err := tx.Put(k, "v1"); err != rpc.OK {
		ts.t.Fatalf("Txn Put(%s) failed: %v", k, err)
	}

	sck2, _ := ts.makeShardCtrlerClnt()
	joined := make(chan struct{})
	go func() {
		sck2.ChangeConfigTo(newcfg)
		close(joined)
	}()

	// The controller keeps retrying the freeze of the locked shard and must
	// not publish the new configuration in the meantime.
	time.Sleep(1 * time.Second)
	if cur := sck.Query(); cur.Num != cfg.Num {
		ts.t.Fatalf("configuration advanced to %d while a transaction held a lock", cur.Num)
	}

	if err := tx.Commit(); err != rpc.OK {
		ts.t.Fatalf("Commit failed: %v", err)
	}

	select {
	case <-joined:
	case <-time.After(60 * time.Second):
		ts.t.Fatalf("reconfiguration did not finish after the commit")
	}

	// The committed value must survive the move of its shard.
	ts.CheckGet(ck, k, "v1", 2)
}
