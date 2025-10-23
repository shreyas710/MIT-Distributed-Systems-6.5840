package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Coordinator struct {
	inputFiles     []string
	nReduce        int
	mapTasks       []MapReduceTask
	reduceTasks    []MapReduceTask
	mapDone        int
	reduceDone     int
	mapComplete    bool
	reduceComplete bool
	mu             sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.]
func (c *Coordinator) RequestTask(args *RequestTaskReply, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mapDone < len(c.mapTasks) {
		reply.TaskID = c.mapDone
		c.mapTasks[c.mapDone].Timestamp = time.Now()
		reply.Task = c.mapTasks[c.mapDone]
		reply.Task.Status = ASSIGNED
		reply.NReduce = c.nReduce
		c.mapDone++
		return nil
	}

	reply.Task.Status = Status(EXIT)
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mapComplete && c.reduceComplete
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		inputFiles:     files,
		nReduce:        nReduce,
		mapTasks:       make([]MapReduceTask, len(files)),
		reduceTasks:    make([]MapReduceTask, nReduce),
		mapDone:        0,
		reduceDone:     0,
		mapComplete:    false,
		reduceComplete: false,
		mu:             sync.Mutex{},
	}

	for i := range c.mapTasks {
		c.mapTasks[i] = MapReduceTask{
			Task:        MAP,
			Status:      UNASSIGNED,
			Timestamp:   time.Now(),
			Index:       i,
			InputFiles:  []string{files[i]},
			OutputFiles: nil,
		}
	}

	for i := range c.reduceTasks {
		c.reduceTasks[i] = MapReduceTask{
			Task:        REDUCE,
			Status:      UNASSIGNED,
			Timestamp:   time.Now(),
			Index:       i,
			InputFiles:  generateInputFiles(i, len(files)),
			OutputFiles: []string{fmt.Sprintf("mr-out-%d", i)},
		}
	}

	c.server()
	return &c
}

func generateInputFiles(i int, n int) []string {
	var inputFiles []string

	for j := 0; j < n; j++ {
		inputFiles = append(inputFiles, fmt.Sprintf("mr-%d-%d", j, i))
	}

	return inputFiles
}
