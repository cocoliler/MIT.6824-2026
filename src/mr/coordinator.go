package mr

import (
	"errors"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

const (
	idle     int = iota // 闲置未分配
	running             // 正在运行
	finished            // 完成
	failed              //失败
)

type MapTaskInfo struct {
	TaskID    int
	Status    int
	StartTime int64
}

type ReduceTaskInfo struct {
	Status    int
	StartTime int64
}

type Coordinator struct {
	// Your definitions here.
	NReduce       int                     // Reduce Task 数量
	MapTasks      map[string]*MapTaskInfo // map 文件名 -> MapTaskInfo
	MapSuccess    bool                    // Map Task 是否全部完成
	muMap         sync.Mutex              // Map 锁, 保护 MapTasks
	ReduceTasks   []*ReduceTaskInfo       // Reduce Task 列表
	ReduceSuccess bool                    // Reduce Task 是否全部完成
	muReduce      sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.

func (c *Coordinator) initTask(files []string) {
	for i, fileName := range files {
		c.MapTasks[fileName] = &MapTaskInfo{
			TaskID: i,
			Status: idle,
		}
	}
	for i := range c.ReduceTasks {
		c.ReduceTasks[i] = &ReduceTaskInfo{
			Status: idle,
		}
	}
}

func (c *Coordinator) AskForTask(args *Msgsend, reply *MsgReply) error {
	if args.MsgType != AskForTask {
		return errors.New("bad message type")
	}

	c.muMap.Lock()

	if c.MapSuccess == false {

		count_map_success := 0
		for filename, taskinfo := range c.MapTasks {
			ok := false
			if taskinfo.Status == idle || taskinfo.Status == failed {
				ok = true
			} else if taskinfo.Status == running {
				curTime := time.Now().Unix()
				if curTime-taskinfo.StartTime > 10 {
					taskinfo.StartTime = curTime
					ok = true
				}
			} else {
				count_map_success++
			}
			if ok {
				reply.MsgType = MapTaskAlloc
				reply.FileName = filename
				reply.NReduce = c.NReduce
				reply.TaskID = taskinfo.TaskID
				taskinfo.Status = running
				taskinfo.StartTime = time.Now().Unix()
				c.muMap.Unlock()
				return nil
			}
		}

		if count_map_success < len(c.MapTasks) {
			reply.MsgType = Wait

			c.muMap.Unlock()

			return nil
		} else {
			c.MapSuccess = true
		}

	}

	c.muMap.Unlock()

	c.muReduce.Lock()

	if c.ReduceSuccess == false {

		count_reduce_success := 0
		for i, taskinfo := range c.ReduceTasks {
			ok := false
			if taskinfo.Status == idle || taskinfo.Status == failed {
				ok = true
			} else if taskinfo.Status == running {
				curTime := time.Now().Unix()
				if curTime-taskinfo.StartTime > 10 {
					taskinfo.StartTime = curTime
					ok = true
				}
			} else {
				count_reduce_success++
			}
			if ok {
				reply.MsgType = ReduceTaskAlloc
				reply.TaskID = i
				taskinfo.Status = running
				taskinfo.StartTime = time.Now().Unix()

				c.muReduce.Unlock()

				return nil
			}
		}

		if count_reduce_success < len(c.ReduceTasks) {
			reply.MsgType = Wait
			c.muReduce.Unlock()
			return nil
		} else {
			c.ReduceSuccess = true
		}

	}

	c.muReduce.Unlock()

	reply.MsgType = Shutdown
	return nil
}

func (c *Coordinator) ReportTask(args *Msgsend, reply *MsgReply) error {

	if args.MsgType == MapSuccess {

		c.muMap.Lock()

		for _, v := range c.MapTasks {
			if v.TaskID == args.TaskID {
				v.Status = finished
				c.muMap.Unlock()
				return nil
			}
		}

		c.muMap.Unlock()

	} else if args.MsgType == ReduceSuccess {
		c.muReduce.Lock()
		c.ReduceTasks[args.TaskID].Status = finished
		c.muReduce.Unlock()
		return nil
	} else if args.MsgType == MapFailed {
		c.muMap.Lock()
		for _, v := range c.MapTasks {
			if v.TaskID == args.TaskID && v.Status == running {
				v.Status = failed
				c.muMap.Unlock()
				return nil
			}
		}
		c.muMap.Unlock()
	} else if args.MsgType == ReduceFailed {
		c.muReduce.Lock()
		if c.ReduceTasks[args.TaskID].Status == running {
			c.ReduceTasks[args.TaskID].Status = failed
		}
		c.muReduce.Unlock()
		return nil
	}
	return nil
}

func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {

	// Your code here.

	c.muMap.Lock()
	for _, v := range c.MapTasks {
		if v.Status != finished {
			c.muMap.Unlock()
			return false
		}
	}
	c.muMap.Unlock()

	c.muReduce.Lock()
	for _, v := range c.ReduceTasks {
		if v.Status != finished {
			c.muReduce.Unlock()
			return false
		}
	}
	c.muReduce.Unlock()

	//time.Sleep(time.Second * 3)

	return true
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		NReduce:     nReduce,
		MapTasks:    make(map[string]*MapTaskInfo),
		ReduceTasks: make([]*ReduceTaskInfo, nReduce),
	}
	c.initTask(files)

	// Your code here.

	c.server(sockname)
	return &c
}
