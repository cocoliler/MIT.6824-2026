package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"

	"6.5840/raftapi"
	tester "6.5840/tester1"
)

const (
	Follower int = iota
	Candidate
	Leader
)

type Entry struct {
	Term int
	Cmd  interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm int     //服务器已看到的最新任期（首次启动时初始化为 0，单调递增）
	votedFor    int     //在当前任期内收到投票的候选人 ID（如果没有则为 null/空）
	log         []Entry //：日志条目；每个条目包含状态机指令，以及该条目被领导者接收时的任期（第一个索引为 1）

	commitIndex int //已知已提交的最高日志条目的索引
	lastApplied int //已应用至状态机的最高日志条目的索引

	nextIndex  []int //对于每个服务器，记录下一次要发送给该服务器的日志条目的索引
	matchIndex []int //：对于每个服务器，记录已知在该服务器上成功复制的最高日志条目的索引

	timeStamp time.Time // 记录收到消息的时间(心跳或append)
	role      int

	lastIncludedIndex int //快照覆盖的最后一个日志索引
	lastIncludedTerm  int //索引 lastIncludedIndex 对应日志条目的任期

	applyCh chan raftapi.ApplyMsg
	killCh  chan struct{}
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role == Leader {
		isleader = true
	} else {
		isleader = false
	}
	term = rf.currentTerm
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist(snapshot []byte) {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastIncludedIndex)
	e.Encode(rf.lastIncludedTerm)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, snapshot)

}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}

	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }

	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []Entry
	var lastIncludedIndex, lastIncludedTerm int

	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedTerm) != nil {
		// error...
		panic("Decode Error")
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log
		rf.lastIncludedIndex = lastIncludedIndex
		rf.lastIncludedTerm = lastIncludedTerm
	}
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex {
		return
	}
	rf.lastIncludedTerm = rf.log[rf.logIndex(index)].Term
	newlog := make([]Entry, len(rf.log[rf.logIndex(index):]))
	copy(newlog, rf.log[rf.logIndex(index):])
	rf.log = newlog
	rf.lastIncludedIndex = index
	rf.persist(snapshot)

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int //候选人的任期
	CandidateID  int //请求投票的候选人 ID
	LastLogIndex int //候选人最后一条日志条目的索引
	LastLogTerm  int //候选人最后一条日志条目的任期
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int  //当前任期
	VoteGranted bool //true 表示候选人获得了选票

}

type AppendEntriesArgs struct {
	Term         int     //领导者的任期
	LeaderId     int     //用于让跟随者可以重定向客户端
	PrevLogIndex int     //紧接在新条目之前的那条日志条目的索引
	PrevLogTerm  int     //prevLogIndex 对应条目的任期
	Entries      []Entry //要存储的日志条目（为空则表示心跳；为提高效率，可能一次发送多个条目）
	LeaderCommit int     //领导者的 commitIndex（已提交的最高索引）
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int //ConflictTerm 这个任期号第一次出现的索引位置
	ConflictTerm  int //与 Leader 冲突的那个前任（或当前）日志项的任期号
}

func (rf *Raft) lastlogIndex() int {
	return len(rf.log) - 1 + rf.lastIncludedIndex
}

func (rf *Raft) lastlogTerm() int {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) logIndex(LogicalIndex int) int {
	return LogicalIndex - rf.lastIncludedIndex
}

func (rf *Raft) logicalIndex(logIndex int) int {
	return logIndex + rf.lastIncludedIndex
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist(rf.persister.ReadSnapshot())
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false

		return
	} else if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.role = Follower
		rf.votedFor = -1
	}
	if rf.lastlogTerm() > args.LastLogTerm || ((rf.lastlogTerm() == args.LastLogTerm) && (rf.lastlogIndex() > args.LastLogIndex)) {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false

		return
	}

	if rf.votedFor == -1 || rf.votedFor == args.CandidateID {
		rf.votedFor = args.CandidateID
		reply.VoteGranted = true
		reply.Term = rf.currentTerm
		rf.timeStamp = time.Now()
	} else {
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
	}

}

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist(rf.persister.ReadSnapshot())
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false

		return
	}

	if args.Term > rf.currentTerm {
		rf.votedFor = -1
	}
	rf.currentTerm = args.Term
	rf.role = Follower
	rf.timeStamp = time.Now()
	reply.Term = rf.currentTerm
	if args.PrevLogIndex >= rf.lastlogIndex()+1 {
		reply.Success = false

		reply.ConflictIndex = rf.lastlogIndex() + 1
		reply.ConflictTerm = -1

		return
	}

	// the part of the request that our snapshot already covers: those
	// entries are known to be committed, so skip them instead of looking
	// at a log index before lastIncludedIndex (logIndex would go negative).
	if args.PrevLogIndex < rf.lastIncludedIndex {
		if args.PrevLogIndex+len(args.Entries) <= rf.lastIncludedIndex {
			// the whole request is covered by the snapshot
			reply.Success = true
			if rf.commitIndex < args.LeaderCommit {
				rf.commitIndex = min(args.LeaderCommit, rf.lastlogIndex())
			}
			return
		}
		args.Entries = args.Entries[rf.lastIncludedIndex-args.PrevLogIndex:]
		args.PrevLogIndex = rf.lastIncludedIndex
		args.PrevLogTerm = rf.lastIncludedTerm
	}

	if rf.log[rf.logIndex(args.PrevLogIndex)].Term != args.PrevLogTerm {
		reply.Success = false
		reply.ConflictTerm = rf.log[rf.logIndex(args.PrevLogIndex)].Term
		i := rf.logIndex(args.PrevLogIndex)
		for i > 0 && rf.log[i].Term == reply.ConflictTerm {
			i -= 1
		}
		reply.ConflictIndex = rf.logicalIndex(i + 1)

		return
	}
	for i := 0; i < len(args.Entries); i++ {
		if args.PrevLogIndex+1+i <= rf.lastlogIndex() {

			if rf.log[rf.logIndex(args.PrevLogIndex+1+i)].Term != args.Entries[i].Term {
				rf.log = rf.log[:rf.logIndex(args.PrevLogIndex+1+i)]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	reply.Success = true

	if rf.commitIndex < args.LeaderCommit {
		rf.commitIndex = min(args.LeaderCommit, rf.lastlogIndex())
	}

}

func (rf *Raft) sendAppendEntrie(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Offset            int
	Data              []byte
	Done              bool
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		rf.mu.Unlock()
		return

	} else if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.role = Follower
		rf.votedFor = -1
	}

	rf.timeStamp = time.Now()
	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		rf.mu.Unlock()
		return
	}
	if args.LastIncludedIndex < rf.lastlogIndex() && args.LastIncludedTerm == rf.log[rf.logIndex(args.LastIncludedIndex)].Term {
		index := rf.logIndex(args.LastIncludedIndex)
		newLog := make([]Entry, len(rf.log[index:]))
		copy(newLog, rf.log[index:])
		rf.log = newLog
	} else {
		rf.log = []Entry{{Term: args.LastIncludedTerm, Cmd: nil}}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.commitIndex = max(rf.commitIndex, rf.lastIncludedIndex)
	rf.lastApplied = max(rf.lastApplied, rf.lastIncludedIndex)

	rf.persist(args.Data)

	rf.mu.Unlock()

	applyMsg := raftapi.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	select {
	case rf.applyCh <- applyMsg:
	case <-rf.killCh:
		return
	}
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	return rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist(rf.persister.ReadSnapshot())
	if rf.role == Leader {
		index = rf.lastlogIndex() + 1
		term = rf.currentTerm
		//
		rf.log = append(rf.log, Entry{Term: term, Cmd: command})
		// replicate the new entry right away instead of waiting for the
		// next heartbeat, so that clients see low latency
		go rf.sendAppendEntries()
	} else {
		isLeader = false
	}

	return index, term, isLeader
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)

	close(rf.killCh)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (3A)
		// Check if a leader election should be started.

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		time.Sleep(10 * time.Millisecond)
		rf.mu.Lock()

		if rf.role == Leader {

			if time.Since(rf.timeStamp) > time.Duration(50)*time.Millisecond {

				rf.timeStamp = time.Now()
				rf.mu.Unlock()
				go rf.sendAppendEntries()
				continue
			}
		} else {

			elapsed := time.Since(rf.timeStamp)
			timeout := time.Duration(200+rand.Int63()%150) * time.Millisecond

			//DPrintf("me=%v role=%v elapsed=%v timeout=%v", rf.me, rf.role, elapsed, timeout)

			if elapsed > timeout {
				//DPrintf("server %v election timeout", rf.me)

				rf.role = Candidate
				rf.currentTerm += 1
				rf.votedFor = rf.me
				rf.timeStamp = time.Now()
				rf.persist(rf.persister.ReadSnapshot())
				rf.mu.Unlock()
				go rf.sendRequestVotes()
				continue
			}
			//DPrintf("1111111111111111")
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) sendRequestVotes() {
	rf.mu.Lock()
	term := rf.currentTerm
	candidateid := rf.me
	lastLogIndex := rf.lastlogIndex()
	lastLogTerm := rf.lastlogTerm()
	votecount := 1
	rf.mu.Unlock()

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(i int) {
			args := &RequestVoteArgs{
				Term:         term,
				CandidateID:  candidateid,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply := &RequestVoteReply{}
			ok := rf.sendRequestVote(i, args, reply)

			if ok {
				rf.mu.Lock()
				if reply.VoteGranted {

					votecount += 1
					if votecount > len(rf.peers)/2 {
						if rf.currentTerm != term || rf.role != Candidate {
							rf.mu.Unlock()
							return
						}
						rf.role = Leader
						rf.timeStamp = time.Now()
						for i := range rf.peers {
							rf.nextIndex[i] = rf.lastlogIndex() + 1
							rf.matchIndex[i] = 0
						}
						rf.mu.Unlock()
						go rf.sendAppendEntries()
						return
					}
					rf.mu.Unlock()
				} else {
					if reply.Term > rf.currentTerm {
						rf.currentTerm = reply.Term
						rf.role = Follower
						rf.votedFor = -1
						rf.persist(rf.persister.ReadSnapshot())
					}
					rf.mu.Unlock()
				}

			}
		}(i)
	}
}

func (rf *Raft) sendAppendEntries() {
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		rf.mu.Lock()

		if rf.nextIndex[i] <= rf.lastIncludedIndex {
			rf.mu.Unlock()
			go rf.sendInstallSnapshots(i)
			continue
		}

		term := rf.currentTerm
		leaderId := rf.me
		prevLogIndex := rf.nextIndex[i] - 1
		prevLogTerm := rf.log[rf.logIndex(prevLogIndex)].Term
		leaderCommit := rf.commitIndex
		entries := make([]Entry, len(rf.log[rf.logIndex(rf.nextIndex[i]):]))

		copy(entries, rf.log[rf.logIndex(rf.nextIndex[i]):])

		rf.mu.Unlock()

		go func(i int) {
			args := &AppendEntriesArgs{
				Term:         term,
				LeaderId:     leaderId,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				LeaderCommit: leaderCommit,
				Entries:      entries,
			}
			for {
				if rf.killed() {
					return
				}

				reply := &AppendEntriesReply{}

				if rf.sendAppendEntrie(i, args, reply) {
					rf.mu.Lock()
					if rf.currentTerm != term || rf.role != Leader {
						// rf.persist()
						rf.mu.Unlock()
						return
					}
					if reply.Success {
						nextIndex := args.PrevLogIndex + len(args.Entries) + 1
						if nextIndex > rf.nextIndex[i] {
							rf.nextIndex[i] = nextIndex
							rf.matchIndex[i] = rf.nextIndex[i] - 1
						}
						for k := rf.lastlogIndex(); k > rf.commitIndex; k-- {
							count := 1
							for j := range rf.peers {
								if j != rf.me && rf.matchIndex[j] >= k {
									count += 1
								}
							}
							if count > len(rf.peers)/2 && rf.log[rf.logIndex(k)].Term == term {
								rf.commitIndex = k
								break
							}
						}

						rf.mu.Unlock()
						return
					} else {
						if reply.Term > rf.currentTerm {
							rf.currentTerm = reply.Term
							rf.role = Follower
							rf.votedFor = -1
							rf.persist(rf.persister.ReadSnapshot())
							rf.mu.Unlock()
							return
						}
						if reply.ConflictTerm == -1 {
							rf.nextIndex[i] = reply.ConflictIndex
						} else {
							idx := -1
							for j := len(rf.log) - 1; j >= 0; j-- {
								if rf.log[j].Term == reply.ConflictTerm {
									idx = j
									break
								}
							}
							if idx != -1 {
								rf.nextIndex[i] = rf.logicalIndex(idx + 1)
							} else {
								rf.nextIndex[i] = reply.ConflictIndex
							}
						}
						if rf.nextIndex[i] < 1 {
							rf.nextIndex[i] = 1
						}
						rf.mu.Unlock()
						return
					}
				} else {
					return
				}
			}

		}(i)

	}
}

func (rf *Raft) sendInstallSnapshots(i int) {
	rf.mu.Lock()
	term := rf.currentTerm
	lastIncludedIndex := rf.lastIncludedIndex
	lastIncludedTerm := rf.lastIncludedTerm
	snapshot := rf.persister.ReadSnapshot()
	rf.mu.Unlock()
	go func(i int) {
		args := &InstallSnapshotArgs{
			Term:              term,
			LeaderId:          rf.me,
			LastIncludedIndex: lastIncludedIndex,
			LastIncludedTerm:  lastIncludedTerm,
			Data:              snapshot,
		}
		reply := &InstallSnapshotReply{}
		if rf.sendInstallSnapshot(i, args, reply) {
			rf.mu.Lock()
			if rf.currentTerm != term || rf.role != Leader {
				rf.mu.Unlock()
				return
			}
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.role = Follower
				rf.votedFor = -1
				rf.persist(rf.persister.ReadSnapshot())
			}
			if rf.nextIndex[i] < lastIncludedIndex+1 {
				rf.nextIndex[i] = lastIncludedIndex + 1
				rf.matchIndex[i] = lastIncludedIndex
			}
			rf.mu.Unlock()
		}
	}(i)

}

func (rf *Raft) applier() {
	defer close(rf.applyCh)
	for rf.killed() == false {
		rf.mu.Lock()
		if rf.commitIndex > rf.lastApplied {
			rf.lastApplied += 1
			applyMsg := raftapi.ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.logIndex(rf.lastApplied)].Cmd,
				CommandIndex: rf.lastApplied,
			}
			rf.mu.Unlock()
			select {
			case rf.applyCh <- applyMsg:
			case <-rf.killCh:
				return
			}
		} else {
			rf.mu.Unlock()
			select {
			case <-time.After(10 * time.Millisecond):
			case <-rf.killCh:
				return
			}
		}
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.role = Follower
	rf.timeStamp = time.Now()
	rf.lastIncludedIndex = 0
	rf.lastIncludedTerm = 0
	rf.log = []Entry{{Term: 0, Cmd: nil}}
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.applyCh = applyCh
	rf.killCh = make(chan struct{})

	rf.nextIndex = make([]int, len(peers))
	for i := range rf.nextIndex {
		rf.nextIndex[i] = 1
	}
	rf.matchIndex = make([]int, len(peers))

	rf.readPersist(persister.ReadRaftState())
	// Your initialization code here (3A, 3B, 3C).
	rf.commitIndex = max(rf.commitIndex, rf.lastIncludedIndex)
	rf.lastApplied = max(rf.lastApplied, rf.lastIncludedIndex)

	// initialize from state persisted before a crash

	// start ticker goroutine to start elections

	go rf.applier()

	go rf.ticker()

	return rf
}
