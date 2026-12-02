package kvraft

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt   *tester.Clnt
	server []string
	mu     sync.Mutex
	choose int
}

// how long to wait before retrying a request that failed
const retryInterval = 10 * time.Millisecond

func MakeClerk(clnt *tester.Clnt, server []string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, server: server}
	// You may add code here.
	return ck
}

// nextServer moves the clerk to the next server.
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

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{Key: key}

	for {
		reply := rpc.GetReply{}
		ok := ck.clnt.Call(ck.curServer(), "KVServer.Get", &args, &reply)
		if ok && reply.Err != rpc.ErrWrongLeader {
			return reply.Value, reply.Version, reply.Err
		}
		// this server is not the leader (or the reply was lost):
		// try the next one, exactly one step per attempt
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

// Put updates key with value only if the version in the
// request matches the version of the key at the server.  If the
// versions numbers don't match, the server should return
// ErrVersion.  If Put receives an ErrVersion on its first RPC, Put
// should return ErrVersion, since the Put was definitely not
// performed at the server. If the server returns ErrVersion on a
// resend RPC, then Put must return ErrMaybe to the application, since
// its earlier RPC might have been processed by the server successfully
// but the response was lost, and the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	retried := false
	for {
		reply := rpc.PutReply{}
		ok := ck.clnt.Call(ck.curServer(), "KVServer.Put", &args, &reply)
		if ok {
			switch reply.Err {
			case rpc.OK:
				return rpc.OK
			case rpc.ErrWrongLeader:
				// the request was not processed by this server; move on
				retried = true
			case rpc.ErrVersion:
				// if an earlier RPC may have been applied, the outcome
				// is unknown to the clerk
				if retried {
					return rpc.ErrMaybe
				}
				return rpc.ErrVersion
			default:
				return reply.Err
			}
		} else {
			// lost the reply: an earlier attempt may have been applied
			retried = true
		}
		// exactly one step per attempt, so that every server is visited
		ck.nextServer()
		time.Sleep(retryInterval)
	}
}

func (ck *Clerk) Leader() int {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	return ck.choose
}
