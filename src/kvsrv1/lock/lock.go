package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck      kvtest.IKVClerk
	res     string
	name    string
	version rpc.Tversion
	err     rpc.Err
	// You may add code here
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, res: lockname, name: kvtest.RandValue(8)}
	// You may add code here
	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {

		value, version, err := lk.ck.Get(lk.res)

		if err == rpc.ErrNoKey {
			err = lk.ck.Put(lk.res, lk.name, 0)
			if err == rpc.OK {
				lk.version = 1
				return
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if value == lk.name {
			// 可能是上次 ErrMaybe
			lk.version = version
			return
		}
		if value == "" {
			err = lk.ck.Put(lk.res, lk.name, version)
			if err == rpc.OK {
				lk.version = version + 1
				return
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	// Your code here

	lk.ck.Put(lk.res, "", lk.version)
}
