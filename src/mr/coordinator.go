package mr

import (
	"fmt"
	"log"
	"sync"
	"time"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

type Coordinator struct {
	// Your definitions here.
	files            []string
	mapTaskStatus    []TaskStatus
	reduceTaskStatus []TaskStatus
	workers          map[string]int
	nReduce          int
	nMap             int
	mapDone          bool
	reduceDone       bool
	mu               sync.Mutex
}

type TaskType int
type ProcessStatus int

const (
	MapTask TaskType = iota
	ReduceTask
	WaitTask
	ExitTask
)

const (
	Waiting ProcessStatus = iota
	Running
	Finished
)

const WaitTime = 500 * time.Millisecond

const TaskTTL = 10 * time.Second

type TaskStatus struct {
	processStatus ProcessStatus
	taskId        int
	workerId      int
	startTime     time.Time
}

type Task struct {
	TaskId   int
	WorkerId int
	TaskType TaskType
	File     string
	NMap     int
	NReduce  int
}

// Your code here -- RPC handlers for the worker to call.

func (c *Coordinator) Register(args *RegisterArgs, reply *RegisterReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	workerId := len(c.workers) + 1
	c.workers[args.Host+":"+args.Port] = workerId
	reply.WorkerId = workerId
	return nil
}

func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.mapDone {
		for i, taskStatus := range c.mapTaskStatus {
			if taskStatus.processStatus == Running && time.Since(taskStatus.startTime) > TaskTTL {
				c.mapTaskStatus[i].workerId = args.WorkerId
				c.mapTaskStatus[i].startTime = time.Now()
				reply.Task = &Task{
					TaskId:   taskStatus.taskId,
					WorkerId: args.WorkerId,
					TaskType: MapTask,
					File:     c.files[taskStatus.taskId],
					NMap:     c.nMap,
					NReduce:  c.nReduce,
				}
				return nil
			}
			if taskStatus.processStatus == Waiting {
				c.mapTaskStatus[i].processStatus = Running
				c.mapTaskStatus[i].workerId = args.WorkerId
				c.mapTaskStatus[i].startTime = time.Now()
				reply.Task = &Task{
					TaskId:   taskStatus.taskId,
					WorkerId: args.WorkerId,
					TaskType: MapTask,
					File:     c.files[taskStatus.taskId],
					NMap:     c.nMap,
					NReduce:  c.nReduce,
				}
				return nil
			}
		}
		reply.Task = &Task{
			TaskType: WaitTask,
		}
		return nil
	} else if !c.reduceDone {
		for i, taskStatus := range c.reduceTaskStatus {
			if taskStatus.processStatus == Running && time.Since(taskStatus.startTime) > TaskTTL {
				c.reduceTaskStatus[i].workerId = args.WorkerId
				c.reduceTaskStatus[i].startTime = time.Now()
				reply.Task = &Task{
					TaskId:   taskStatus.taskId,
					WorkerId: args.WorkerId,
					TaskType: ReduceTask,
					NMap:     c.nMap,
					NReduce:  c.nReduce,
				}
				return nil
			}
			if taskStatus.processStatus == Waiting {
				c.reduceTaskStatus[i].processStatus = Running
				c.reduceTaskStatus[i].workerId = args.WorkerId
				c.reduceTaskStatus[i].startTime = time.Now()
				reply.Task = &Task{
					TaskId:   taskStatus.taskId,
					WorkerId: args.WorkerId,
					TaskType: ReduceTask,
					NMap:     c.nMap,
					NReduce:  c.nReduce,
				}
				return nil
			}
		}
		reply.Task = &Task{
			TaskType: WaitTask,
		}
		return nil
	}
	reply.Task = &Task{
		TaskType: ExitTask,
	}
	return nil
}

func (c *Coordinator) Report(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	task := args.Task

	switch task.TaskType {
	case MapTask:
		if err := c.updateTaskStatus(c.mapTaskStatus, task); err != nil {
			return err
		}
		if c.allTasksFinished(c.mapTaskStatus) {
			c.mapDone = true
		}
	case ReduceTask:
		if err := c.updateTaskStatus(c.reduceTaskStatus, task); err != nil {
			return err
		}
		if c.allTasksFinished(c.reduceTaskStatus) {
			c.reduceDone = true
		}
	default:
		return fmt.Errorf("unknown task type: %d", task.TaskType)
	}

	return nil
}

// updateTaskStatus updates the status of a specific task and returns an error if the task is not in the expected state.
func (c *Coordinator) updateTaskStatus(taskStatuses []TaskStatus, task *Task) error {
	for i, ts := range taskStatuses {
		if ts.taskId == task.TaskId {
			if ts.workerId == task.WorkerId && ts.processStatus == Running {
				taskStatuses[i].processStatus = Finished
				return nil
			}
			return fmt.Errorf("task %d is not in the expected state", task.TaskId)
		}
	}
	return fmt.Errorf("task %d not found", task.TaskId)
}

// allTasksFinished checks if all tasks in the given task statuses are finished.
func (c *Coordinator) allTasksFinished(taskStatuses []TaskStatus) bool {
	for _, ts := range taskStatuses {
		if ts.processStatus != Finished {
			return false
		}
	}
	return true
}

// Example an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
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

// Done main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {

	// Your code here.
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.mapDone && c.reduceDone
}

// MakeCoordinator create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.files = files
	c.nReduce = nReduce
	c.nMap = len(files)
	c.mapTaskStatus = make([]TaskStatus, c.nMap)
	c.reduceTaskStatus = make([]TaskStatus, c.nReduce)
	c.mapDone = false
	c.reduceDone = false
	c.mu = sync.Mutex{}
	for i := 0; i < c.nMap; i++ {
		c.mapTaskStatus[i] = TaskStatus{processStatus: Waiting, taskId: i}
	}
	for i := 0; i < c.nReduce; i++ {
		c.reduceTaskStatus[i] = TaskStatus{processStatus: Waiting, taskId: i}
	}
	c.workers = make(map[string]int)

	c.server()
	return &c
}
