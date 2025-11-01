package mr

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"time"
)
import "log"
import "net/rpc"
import "hash/fnv"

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
	port := string(string(rand.Intn(10000)))
	workerId := Register(host, port)
	for {
		task := RequestTask(workerId)
		switch task.TaskType {
		case MapTask:
			doMapTask(task, mapf)
		case ReduceTask:
			doReduceTask(task, reducef)
		case WaitTask:
			time.Sleep(time.Second * 10)
		case ExitTask:
			return
		default:
			log.Fatalf("Unknown task type %v", task.TaskType)
		}
		Report()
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
	file, err := os.Open(Task.file)
	if err != nil {
		log.Fatalf("Open file %s failed!", Task.file)
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("ReadAll file %s failed!", Task.file)
	}
	file.Close()
	// call map func
	kva := mapf(Task.file, string(content))
	// partition key-value pairs.
	partitions := make([][]KeyValue, Task.nReduce)
	for _, kv := range kva {
		reduceTaskNum := ihash(kv.Key) % Task.nReduce
		partitions[reduceTaskNum] = append(partitions[reduceTaskNum], kv)
	}
	// write to kva files.
	for i := 0; i < Task.nReduce; i++ {
		// create temp file
		tempFileName := fmt.Sprintf("mr-%d-%d", Task.file, i)
		tempFile, err := os.Create(tempFileName)
		defer tempFile.Close()
		if err != nil {
			log.Fatalf("WriteAll tempFile %s failed!", tempFileName)
		}
		enc := json.NewEncoder(tempFile)
		for _, kv := range partitions[i] {
			err := enc.Encode(&kv)
			if err != nil {
				log.Fatalf("WriteAll tempFile %s failed!", tempFileName)
			}
		}
	}
}

func doReduceTask(Task *Task, reducef func(string, []string) string) {
	// read kva files.
	pattern := fmt.Sprintf("mr-*-%d", Task.file)
	files, err := filepath.Glob(pattern)
	if err != nil {
		log.Fatalf("filepath.Glob %s failed!", pattern)
	}
	kva := []KeyValue{}
	for _, filename := range files {
		file, err := os.Open(filename)
		if err != nil {
			log.Fatalf("Open file %s failed!", filename)
		}
		defer file.Close()
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
	}
	// sort key-value pairs by key.
	sort.Sort(ByKey(kva))

	ofilename := fmt.Sprintf("mr-out-%d", Task.TaskId)
	ofile, err := os.CreateTemp("", ofilename)
	if err != nil {
		log.Fatalf("CreateTemp file %s failed!", ofilename)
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
		fmt.Fprintf(ofile, "%v %v\n", kva[i].Key, output)

		i = j
	}
}

func Report() {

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
