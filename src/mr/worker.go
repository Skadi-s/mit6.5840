package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"math/rand"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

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

	// Your worker implementation here.
	host := "localhost"
	port := strconv.Itoa(rand.Intn(10000))
	workerId := Register(host, port)
	for {
		task := RequestTask(workerId)
		switch task.TaskType {
		case MapTask:
			doMapTask(task, mapf)
			Report(task)
		case ReduceTask:
			doReduceTask(task, reducef)
			Report(task)
		case WaitTask:
			time.Sleep(time.Second * 10)
		case ExitTask:
			return
		default:
			log.Fatalf("Unknown task type %v", task.TaskType)
		}
	}
	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

func Register(host string, port string) int {
	args := RegisterArgs{Host: host, Port: port}
	reply := RegisterReply{}
	ok := call("Coordinator.Register", &args, &reply)
	if !ok {
		log.Fatalf("Register RPC failed! Host: %s Port: %s", host, port)
	}
	return reply.WorkerId
}

func RequestTask(workerId int) *Task {
	args := RequestTaskArgs{WorkerId: workerId}
	reply := RequestTaskReply{}
	ok := call("Coordinator.RequestTask", &args, &reply)
	if !ok {
		log.Fatalf("RequestTask RPC failed! WorkerId: %d", workerId)
	}
	return reply.Task
}

func doMapTask(Task *Task, mapf func(string, string) []KeyValue) {
	// open file
	file, err := os.Open(Task.File)
	if err != nil {
		log.Fatalf("Open file %s failed!", Task.File)
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("ReadAll file %s failed!", Task.File)
	}
	file.Close()
	// call map func
	kva := mapf(Task.File, string(content))
	// partition key-value pairs.
	partitions := make([][]KeyValue, Task.NReduce)
	for _, kv := range kva {
		reduceTaskNum := ihash(kv.Key) % Task.NReduce
		partitions[reduceTaskNum] = append(partitions[reduceTaskNum], kv)
	}
	// write to kva files.
	for i := 0; i < Task.NReduce; i++ {
		// create temp file
		finalName := fmt.Sprintf("mr-%d-%d", Task.TaskId, i)
		temp, err := os.CreateTemp(".", "mr-temp-*")
		if err != nil {
			log.Fatalf("CreateTemp file failed!: %v", err)
			enc := json.NewEncoder(temp)
			for _, kv := range partitions[i] {
				err := enc.Encode(&kv)
				if err != nil {
					log.Fatalf("WriteAll tempFile %s failed!", temp)
				}
			}
			temp.Close()
			if err := os.Rename(temp.Name(), finalName); err != nil {
				log.Fatalf("Rename file %s to %s failed!", temp.Name(), finalName)
			}
		}
	}
}

func doReduceTask(Task *Task, reducef func(string, []string) string) {
	// read kva files.
	kva := []KeyValue{}
	for i := 0; i < Task.NMap; i++ {
		filename := fmt.Sprintf("mr-%d-%d", i, Task.TaskId)
		file, err := os.Open(filename)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			log.Fatalf("Open file %s failed!", filename)
		}
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		file.Close()
	}
	// sort key-value pairs by key.
	sort.Sort(ByKey(kva))

	finalName := fmt.Sprintf("mr-out-%d", Task.TaskId)
	temp, err := os.CreateTemp(".", "mr-out-temp-*")
	if err != nil {
		log.Fatalf("CreateTemp file failed!: %v", err)
	}

	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(temp, "%v %v\n", kva[i].Key, output)
		i = j
	}
	temp.Close()
	if err := os.Rename(temp.Name(), finalName); err != nil {
		log.Fatalf("Rename file %s to %s failed!", temp.Name(), finalName)
	}
}

func Report(task *Task) {
	args := ReportTaskArgs{Task: task}
	reply := ReportTaskReply{}
	ok := call("Coordinator.Report", &args, &reply)
	if !ok {
		log.Fatalf("ReportTask RPC failed! TaskId: %d", task.TaskId)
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
