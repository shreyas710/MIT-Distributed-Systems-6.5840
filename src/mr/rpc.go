package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
	"time"
)

// Add your RPC definitions here.
type Task int

const (
	EXIT Task = iota
	WAIT
	MAP
	REDUCE
)

type Status int

const (
	UNASSIGNED Status = iota
	ASSIGNED
	FINISHED
)

type MapReduceTask struct {
	Task        Task
	Status      Status
	Timestamp   time.Time
	Index       int
	InputFiles  []string
	OutputFiles []string
}

type RequestTaskReply struct {
	TaskID  int
	Task    MapReduceTask
	NReduce int
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
