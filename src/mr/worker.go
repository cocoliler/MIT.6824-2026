package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.

	for {
		replyMsg := CallTask()

		if replyMsg == nil {
			time.Sleep(time.Second)
			continue
		}

		switch replyMsg.MsgType {
		case MapTaskAlloc:
			err := DoMapTask(replyMsg, mapf)
			if err == nil {
				_ = CallReport(MapSuccess, replyMsg.TaskID)
			} else {
				_ = CallReport(MapFailed, replyMsg.TaskID)
			}

		case ReduceTaskAlloc:
			err := DoReduceTask(replyMsg, reducef)
			if err == nil {
				_ = CallReport(ReduceSuccess, replyMsg.TaskID)
			} else {
				_ = CallReport(ReduceFailed, replyMsg.TaskID)
			}
		case Wait:
			time.Sleep(100 * time.Millisecond)
		case Shutdown:
			os.Exit(0)
		}

	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

func DoMapTask(reply *MsgReply, mapf func(string, string) []KeyValue) error {
	file, err := os.Open(reply.FileName)
	if err != nil {
		return err
	}
	content, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	file.Close()
	kva := mapf(reply.FileName, string(content))

	tmpFiles := make([]*os.File, reply.NReduce)
	encoders := make([]*json.Encoder, reply.NReduce)

	dir, _ := os.Getwd()

	for _, kv := range kva {
		reduceTaskNum := ihash(kv.Key) % reply.NReduce
		if encoders[reduceTaskNum] == nil {
			tempFile, err := os.CreateTemp(dir, fmt.Sprintf("mr-map-tmp-%d", reduceTaskNum))
			if err != nil {
				return err
			}

			tmpFiles[reduceTaskNum] = tempFile
			encoders[reduceTaskNum] = json.NewEncoder(tempFile)
		}
		err := encoders[reduceTaskNum].Encode(&kv)
		if err != nil {
			return err
		}
	}
	for i, file := range tmpFiles {
		if file != nil {
			fileName := file.Name()
			file.Close()
			newName := fmt.Sprintf("mr-out-%d-%d", reply.TaskID, i)
			if err := os.Rename(fileName, newName); err != nil {
				return err
			}
		}
	}
	return nil

}

func DoReduceTask(reply *MsgReply, reducef func(string, []string) string) error {
	key_id := reply.TaskID
	k_vs := map[string][]string{}
	dir, _ := os.Getwd()
	fileList, err := ReadSpecificFile(key_id, dir)
	if err != nil {
		return err
	}
	for _, file := range fileList {
		dec := json.NewDecoder(file)

		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err == io.EOF {
				break
			} else if err != nil {
				return err
			}
			k_vs[kv.Key] = append(k_vs[kv.Key], kv.Value)
		}
		file.Close()
	}
	var keys []string
	for k := range k_vs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	oname := "mr-out-" + strconv.Itoa(reply.TaskID)
	ofile, err := os.Create(oname)
	if err != nil {
		return err
	}
	defer ofile.Close()
	for _, key := range keys {
		output := reducef(key, k_vs[key])
		_, err := fmt.Fprintf(ofile, "%v %v\n", key, output)
		if err != nil {
			return err
		}
	}
	DelFileByReduceId(reply.TaskID, dir)
	return nil
}

func ReadSpecificFile(targetNumber int, path string) (fileList []*os.File, err error) {
	pattern := fmt.Sprintf(`^mr-out-\d+-%d$`, targetNumber)
	regex, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	files, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}

	for _, fileEntry := range files {
		if fileEntry.IsDir() {
			continue
		}
		fileName := fileEntry.Name()
		if regex.MatchString(fileName) {
			filePath := filepath.Join(path, fileEntry.Name())
			file, err := os.Open(filePath)
			if err != nil {
				log.Fatalf("cannot open %v", filePath)

				return nil, err
			}
			fileList = append(fileList, file)
		}
	}
	return fileList, nil

}

func DelFileByReduceId(targetNumber int, path string) error {
	pattern := fmt.Sprintf(`^mr-out-\d+-%d$`, targetNumber)
	regex, err := regexp.Compile(pattern)
	if err != nil {
		return err
	}

	files, err := os.ReadDir(path)
	if err != nil {
		return err
	}

	for _, fileEntry := range files {
		if fileEntry.IsDir() {
			continue
		}
		fileName := fileEntry.Name()
		if regex.MatchString(fileName) {
			filePath := filepath.Join(path, fileEntry.Name())
			err := os.Remove(filePath)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func CallReport(successType int, taskID int) bool {
	args := Msgsend{
		MsgType: successType,
		TaskID:  taskID,
	}
	err := call("Coordinator.ReportTask", &args, nil)
	return err
}

func CallTask() *MsgReply {
	args := Msgsend{
		MsgType: AskForTask,
	}
	reply := MsgReply{}

	err := call("Coordinator.AskForTask", &args, &reply)
	if err == true {
		return &reply
	} else {
		return nil
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
