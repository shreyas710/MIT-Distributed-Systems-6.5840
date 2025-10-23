package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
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

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		args := RequestTaskReply{}
		reply := RequestTaskReply{}

		res := call("Coordinator.RequestTask", &args, &reply)
		if !res {
			break
		}

		fmt.Println(reply.TaskID)

		switch reply.Task.Task {
		case MAP:
			doMap(&reply, mapf)
		// case REDUCE:
		// 	doReduce(&reply, reducef)
		// case WAIT:
		// 	time.Sleep(1 * time.Second)
		case EXIT:
			os.Exit(0)
		default:
			time.Sleep(1 * time.Second)
		}
	}
}

func doMap(reply *RequestTaskReply, mapf func(string, string) []KeyValue) {
	file, err := os.Open(reply.Task.InputFiles[0])
	if err != nil {
		log.Fatalf("cannot open %v", reply.Task.InputFiles[0])
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", reply.Task.InputFiles[0])
	}
	file.Close()
	kva := mapf(reply.Task.InputFiles[0], string(content))
	intermediate := make([][]KeyValue, reply.NReduce)
	for _, kv := range kva {
		id := ihash(kv.Key) % reply.NReduce
		intermediate[id] = append(intermediate[id], kv)
	}

	for id, kva := range intermediate {
		oname := fmt.Sprintf("mr-%d-%d", reply.Task.Index, id)
		ofile, _ := ioutil.TempFile("", oname)
		enc := json.NewEncoder(ofile)
		for _, kv := range kva {
			enc.Encode(&kv)
		}
		ofile.Close()
		os.Rename(ofile.Name(), oname)
	}

	reply.Task.Status = FINISHED
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
