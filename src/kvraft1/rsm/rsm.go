package rsm

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	raft "6.5840/raft1"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.

	Me  int
	Id  int
	Req any
}

type Waiter struct {
	Waiterchan chan any
	Me         int
	Id         int
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	nextid       int
	persister    *tester.Persister

	waiter map[int]Waiter
	// Your definitions here.
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		waiter:       make(map[int]Waiter),
		nextid:       0,
		persister:    persister,
	}
	if !tester.UseRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}

	// restore the state machine from the persisted snapshot before
	// applying any commands; Raft itself does not replay the snapshot
	// through applyCh on restart.
	if data := persister.ReadSnapshot(); len(data) > 0 {
		rsm.sm.Restore(data)
	}

	go rsm.readApplych()
	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {

	return rsm.rf
}

func (rsm *RSM) readApplych() any {
	for msg := range rsm.applyCh {
		if msg.SnapshotValid {
			rsm.mu.Lock()
			// any request waiting on an index covered by the snapshot
			// can no longer be answered by this server
			for k, v := range rsm.waiter {
				if k <= msg.SnapshotIndex {
					close(v.Waiterchan)
					delete(rsm.waiter, k)
				}
			}
			rsm.mu.Unlock()
			rsm.sm.Restore(msg.Snapshot)
			continue
		}
		if msg.CommandValid {
			op := msg.Command.(Op)
			rep := rsm.sm.DoOp(op.Req)
			rsm.mu.Lock()
			val, ok := rsm.waiter[msg.CommandIndex]
			if ok {
				if op.Me != val.Me || op.Id != val.Id {
					// the entry at this index came from another leader, so
					// our submissions at this index and beyond were lost
					for k, v := range rsm.waiter {
						if k >= msg.CommandIndex {
							close(v.Waiterchan)
							delete(rsm.waiter, k)
						}
					}
				} else {
					delete(rsm.waiter, msg.CommandIndex)
					select {
					case val.Waiterchan <- rep:
					default:
					}
				}
			}
			rsm.mu.Unlock()
			rsm.maybeSnapshot(msg.CommandIndex)
		}

	}
	rsm.mu.Lock()
	for k, v := range rsm.waiter {
		close(v.Waiterchan)
		delete(rsm.waiter, k)
	}
	rsm.mu.Unlock()
	return nil

}

// maybeSnapshot asks the state machine for a snapshot if Raft's persisted
// state has grown too large.  It is only called from readApplych, so the
// state machine is not executing another operation at the same time.
func (rsm *RSM) maybeSnapshot(index int) {
	if rsm.maxraftstate == -1 || rsm.rf == nil {
		return
	}
	if rsm.rf.PersistBytes() < rsm.maxraftstate {
		return
	}
	if data := rsm.sm.Snapshot(); data != nil {
		rsm.rf.Snapshot(index, data)
	}
}

// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {

	// Submit creates an Op structure to run a command through Raft;
	// for example: op := Op{Me: rsm.me, Id: id, Req: req}, where req
	// is the argument to Submit and id is a unique id for the op.

	// your code here

	rsm.mu.Lock()
	id := rsm.nextid
	rsm.nextid++

	op := Op{Me: rsm.me, Id: id, Req: req}
	// Start is called with rsm.mu held so that the waiter is registered
	// before readApplych can look for it.
	index, term, isLeader := rsm.rf.Start(op)
	if isLeader {
		ch := Waiter{
			Waiterchan: make(chan any, 1),
			Me:         rsm.me,
			Id:         id,
		}
		rsm.waiter[index] = ch
		rsm.mu.Unlock()
		for {
			select {
			case v, ok := <-ch.Waiterchan:
				if !ok {
					return rpc.ErrWrongLeader, nil
				}
				return rpc.OK, v
			case <-time.After(50 * time.Millisecond):
				curterm, isleader := rsm.rf.GetState()
				if !isleader || curterm != term {
					rsm.mu.Lock()
					if cur, exist := rsm.waiter[index]; exist && cur.Me == rsm.me && cur.Id == id {
						delete(rsm.waiter, index)
					}
					rsm.mu.Unlock()
					return rpc.ErrWrongLeader, nil
				}

			}
		}
	}
	rsm.mu.Unlock()
	return rpc.ErrWrongLeader, nil // i'm dead, try another server.
}
