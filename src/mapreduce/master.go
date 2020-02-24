package mapreduce

import "container/list"
import "fmt"

type WorkerInfo struct {
	address string
	// You can add definitions here.
}

// Clean up all workers by sending a Shutdown RPC to each one of them Collect
// the number of jobs each work has performed.
func (mr *MapReduce) KillWorkers() *list.List {
	l := list.New()
	for _, w := range mr.Workers {
		DPrintf("DoWork: shutdown %s\n", w.address)
		args := &ShutdownArgs{}
		var reply ShutdownReply
		ok := call(w.address, "Worker.Shutdown", args, &reply)
		if ok == false {
			fmt.Printf("DoWork: RPC %s shutdown error\n", w.address)
		} else {
			l.PushBack(reply.Njobs)
		}
	}
	return l
}

func (mr *MapReduce) RunMaster() *list.List {
	// Your code here
	var doJob = func(file string, operation JobType, jobNumber int, numOtherPhase int, worker string) bool {
		args := DoJobArgs{
			File:          file,
			Operation:     operation,
			JobNumber:     jobNumber,
			NumOtherPhase: numOtherPhase,
		}

		reply := &DoJobReply{}

		ok := call(worker, "Worker.DoJob", args, &reply)

		return ok
	}

	var doReduceJob = func(worker string, jobNumber int) bool {
		return doJob(mr.file, Reduce, jobNumber, mr.nMap, worker)
	}

	var doMapJob = func(worker string, jobNumber int) bool {
		return doJob(mr.file, Map, jobNumber, mr.nReduce, worker)
	}

	mapChannel := make(chan int, mr.nMap) // be used to ensure finishing all map jobs before reduce stage
	defer close(mapChannel)
	for i := 0; i < mr.nMap; i++ {
		go func(index int) {
			for {
				var ok bool = false
				var worker string
				select {
				case worker = <-mr.idleChannel:
					ok = doMapJob(worker, index)

				case worker = <-mr.registerChannel:
					ok = doMapJob(worker, index)
				}

				if ok {
					mapChannel <- index
					mr.idleChannel <- worker
					return
				}
			}
		}(i)
	}

	for i := 0; i < mr.nMap; i++ {
		<-mapChannel

	}

	reduceChannel := make(chan int, mr.nMap) // to ensure finishing all reduce works before kill worker
	defer close(reduceChannel)

	for i := 0; i < mr.nReduce; i++ {
		go func(index int) {
			for {
				var ok bool = false
				var worker string
				select {
				case worker = <-mr.idleChannel:
					ok = doReduceJob(worker, index)

				case worker = <-mr.registerChannel:
					ok = doReduceJob(worker, index)
				}

				if ok {
					reduceChannel <- index
					mr.idleChannel <- worker
					return
				}
			}
		}(i)
	}

	for i := 0; i < mr.nReduce; i++ {
		<-reduceChannel
	}
	return mr.KillWorkers()
}
