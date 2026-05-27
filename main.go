package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"sort"
	"strings"
	"time"

	// Link to the Go code for the RPCs and messages
	primespb "primes/primes/primespb"

	"google.golang.org/grpc"
)

// Dispatcher Server struct: implements service
type DispatcherServer struct {
	// Struct generated automatically by gRPC from primes.proto
	// Automatically satisfying the gRPC interface
	// Getting default "not implemented" methods
	// Avoiding compile errors when haven't implemented all RPCs yet
	primespb.UnimplementedDispatcherServiceServer

	// A Go channel with pointers to job messages
	jobChan chan *primespb.Job
}

// Consolidator Server struct: implements service
type ConsolidatorServer struct {
	// Struct generated automatically by gRPC from primes.proto
	// Automatically satisfying the gRPC interface
	// Getting default "not implemented" methods
	// Avoiding compile errors when haven't implemented all RPCs yet
	primespb.UnimplementedConsolidatorServiceServer

	// A Go channel with pointers to result messages
	resultChan chan *primespb.Result
	// Stores total amount of primes
	totalPrimes int64

	// Total number of jobs expected
	totalNumJobs int64

	// How many results consolidator received
	resultsReceived int64

	// Whether or not the result queue has closed
	closed bool

	// Signals we are done with the consolidator
	done chan struct{}

	// Keeps track of how many jobs each worker does
	workerJobCounts map[int32]int64
}

// Constructor for the Dispatcher Server
// filePath: path to the file with all the integers
// N: size of the job
func NewDispatcherServer(filePath string, N int) *DispatcherServer {
	// Pointer to Dispatcher Server
	ds := &DispatcherServer{
		// The job channel: channel of job pointers
		// 128 buffer size
		jobChan: make(chan *primespb.Job, 128),
	}

	// Starts generating jobs
	go ds.generateJobs(filePath, N)

	// Returns pointer to Dispatcher Server
	return ds
}

// Constructor for the Consolidator Server
func NewConsolidatorServer(totalNumJobs int64) *ConsolidatorServer {
	// Pointer to Consolidator Server
	cs := &ConsolidatorServer{
		// The result channel: channel of result pointers
		// 128 buffer size
		resultChan: make(chan *primespb.Result, 128),
		// Total primes found in the file
		totalPrimes: 0,
		// Total number of jobs to expect results for
		totalNumJobs: totalNumJobs,
		// Total number of jobs we have currently received results for
		resultsReceived: 0,
		// Whether or not the result queue has closed
		closed: false,
		// Signals that the consolidator is done
		done: make(chan struct{}),
		// Keeps track of how many jobs each worker does
		workerJobCounts: make(map[int32]int64),
	}

	// Start processing results being sent from the Workers
	go cs.processResults()

	// Returns pointer to Consolidator Server
	return cs
}

// How Dispatcher Server creates jobs
func (d *DispatcherServer) generateJobs(filePath string, N int) {
	// Close the job channel when Dispatcher it does creating jobs
	defer close(d.jobChan)

	// Gets file info
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		log.Fatalf("Failed to get file info: %v", err)
	}

	// The size of the file in bytes
	fileSize := fileInfo.Size()
	// Present offset from the beginning of the file
	var offset int64 = 0
	// Length of the job
	var jobLength int64 = int64(N)

	// This will store the total number of jobs created. When all jobs are created, send this total to consolidator so it knows when to close its result queue
	var totalNumJobs int = 0

	// While not off the end of the file
	for offset < fileSize {
		// For the final job:
		// If offset + length of job is greater than size of file -> will go off the file
		if offset+jobLength > fileSize {
			// Size of the final job
			jobLength = fileSize - offset
		}

		// Increment total number of jobs by one
		totalNumJobs += 1

		// Creates a pointer to a job message
		job := &primespb.Job{
			StartPoint:      offset,
			LengthFromStart: jobLength,
			FilePath:        filePath,
			NoMoreJobs:      false,
		}

		//fmt.Printf("startPoint: %d, LengthFromStart: %d, FilePath: %s\n", job.StartPoint, job.LengthFromStart, job.FilePath)

		// Puts job message into Dispatcher Server's job channel
		d.jobChan <- job
		// Increases the offset for the starting point of the next job
		offset += jobLength
	}

	//fmt.Printf("Total number of jobs in func: %d\n", totalNumJobs)

}

// RPC: Worker requests for a job and Dispatcher gives it
// d *DispatcherServer: pointer to Dispatcher Server
// ctx context.Context: request metadata, deadlines, cancellation
// req *primespb.JobRequest: Worker's request message
// *primespb.Job: job Dispatcher gives back
// error: gRPC error if something goes wrong
func (d *DispatcherServer) GetJob(ctx context.Context, req *primespb.JobRequest) (*primespb.Job, error) {
	// Returns job from job channel
	job, ok := <-d.jobChan

	// If job channel is closed and empty
	// Return this type of message:
	if !ok {
		return &primespb.Job{
			NoMoreJobs: true,
		}, nil
	}

	// If job channel has a job, return the job
	// "nil" means no error
	return job, nil
}

// Receive result from Worker -> send Worker back empty message
func (cs *ConsolidatorServer) SubmitResult(ctx context.Context, result *primespb.Result) (*primespb.Empty, error) {
	// Bacl result from Worker into result channel
	cs.resultChan <- result
	// Send back empty message
	return &primespb.Empty{}, nil
}

// Takes results given to the channel by the Workers, add them to the total amount of primes
func (cs *ConsolidatorServer) processResults() {
	// Takes a result message from the channel
	for result := range cs.resultChan {
		// Adds it to the total
		cs.totalPrimes += result.NumPrimesFound

		// Add the job to the total
		cs.resultsReceived += 1

		// Add 1 to the total number of jobs completed by that worker
		cs.workerJobCounts[result.WorkerId]++

		//log.Printf("Total primes = %d", cs.totalPrimes)
		//log.Printf("Total number jobs = %d", cs.resultsReceived)
		//log.Printf("Worker ID = %d", result.WorkerId)

		// If consolidator is received all jobs
		if cs.resultsReceived == cs.totalNumJobs {
			fmt.Printf("Total jobs = %d\n", cs.totalNumJobs)

			fmt.Printf("Total primes = %d\n", cs.totalPrimes)

			// Goes through all workers, prints the total number of jobs they completed
			//for workerID, count := range cs.workerJobCounts {
			//log.Printf("Worker %d completed %d jobs", workerID, count)
			//}

			mathStuff(cs.workerJobCounts)

			// Set the result queue as "closed" to let the worker know to exit
			cs.closed = true

			// This signals to main that the consolidator is finished
			close(cs.done)
		}

	}

}

// Start Dispatcher Server
// filePath: Path to the file with the integers
// N: job size
// port: where the server listens
func startDispatcherServer(filePath string, N int, port string) *grpc.Server {
	// Opens network socket on port using TCP protocol to listen for connections
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	// Handles networking, RPC protocol
	grpcServer := grpc.NewServer()

	// Creates jobs, gives them to Workers
	dispatcher := NewDispatcherServer(filePath, N)

	// Connects the two
	primespb.RegisterDispatcherServiceServer(grpcServer, dispatcher)

	log.Printf("Dispatcher running on %s\n", port)

	// Serve:
	// 1. Accept connection
	// 2. Decode RPC
	// 3. Call GetJob method
	// 4. Send response

	// go: makes it so the server runs in the background so the function can return to main
	go func() {
		err := grpcServer.Serve(lis)
		if err != nil {
			log.Printf("Dispatcher gRPC server error: %v", err)
		}
	}()

	return grpcServer
}

// Start Consolidator Server
// port: where the server listens
func startConsolidatorServer(port string, totalNumJobs int64) (*ConsolidatorServer, *grpc.Server) {
	// Opens network socket on port using TCP protocol to listen for connections
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	// Handles networking, RPC protocol
	grpcServer := grpc.NewServer()

	// Receives results from workers, totals them
	consolidator := NewConsolidatorServer(totalNumJobs)

	// Connects the two
	primespb.RegisterConsolidatorServiceServer(grpcServer, consolidator)

	log.Printf("Consolidator running on %s\n", port)

	// Serve:
	// 1. Accept connection
	// 2. Decode RPC
	// 3. Call GetJob method
	// 4. Send response

	// go: makes it so the server runs in the background so the function can return to main
	go func() {
		err := grpcServer.Serve(lis)
		if err != nil {
			log.Printf("Consolidator server stopped with error: %v", err)
		}
	}()

	return consolidator, grpcServer
}

// Receive empty message from Worker -> send Worker back whether or not the results queue is closed
func (cs *ConsolidatorServer) IsClosed(ctx context.Context, _ *primespb.Empty) (*primespb.CloseStatus, error) {
	return &primespb.CloseStatus{
		Closed: cs.closed,
	}, nil
}

// For getting min, max, average median
func mathStuff(workerJobCounts map[int32]int64) {
	// Stores number of jobs completed for each worker
	numJobsCompleted := []int64{}
	// Store worker ID for each worker
	workerIDs := []int32{}

	// Go through each key-value pair in the map, put them in their own lists
	for id, count := range workerJobCounts {
		workerIDs = append(workerIDs, id)
		numJobsCompleted = append(numJobsCompleted, count)
	}

	// For finding worker that did least number of jobs
	// Start with the first worker
	min := numJobsCompleted[0]
	minWorker := workerIDs[0]

	// Go through each value for number of jobs completed
	for i := range numJobsCompleted {
		// If current jobs completed is less than previous minimum jobs completed
		if numJobsCompleted[i] < min {
			// Store the worker ID and their number of jobs
			min = numJobsCompleted[i]
			minWorker = workerIDs[i]
		}
	}

	fmt.Printf("Least jobs: worker %d, %d jobs completed\n", minWorker, min)

	// For finding worker that did the most jobs
	// Start with the first worker
	max := numJobsCompleted[0]
	maxWorker := workerIDs[0]

	// Go through each value for number of jobs completed
	for i := range numJobsCompleted {
		// If current jobs completed is more than previous maximum jobs completed
		if numJobsCompleted[i] > max {
			// Store the worker ID and their number of jobs
			max = numJobsCompleted[i]
			maxWorker = workerIDs[i]
		}
	}

	fmt.Printf("Most jobs: worker %d, %d jobs completed\n", maxWorker, max)

	// For finding average number of jobs worked
	var total float64 = 0
	// Loops through all number of jobs completed
	for _, val := range numJobsCompleted {
		// Totals all jobs completed
		total += float64(val)
	}

	// divide by the amount of workers to get the average
	avg := total / float64(len(numJobsCompleted))
	fmt.Printf("Average jobs: %f\n", avg)

	// Sort in increasing order
	sort.Slice(numJobsCompleted, func(i, j int) bool {
		return numJobsCompleted[i] < numJobsCompleted[j]
	})

	// Storing index of median
	var midPoint = 0

	// If even number of workers
	if len(numJobsCompleted)%2 == 0 {
		// Midpoint is amount of workers / 2
		midPoint = len(numJobsCompleted) / 2
		// Add the 2 middle numbers together, divide by 2
		median := (float64(numJobsCompleted[midPoint]) + float64(numJobsCompleted[midPoint-1])) / 2
		fmt.Printf("Median jobs: %f\n", median)
		// Odd number of workers
	} else {
		// Midpoint is amount of workers / 2
		midPoint = len(numJobsCompleted) / 2
		// Middle number
		median := numJobsCompleted[midPoint]
		fmt.Printf("Median jobs: %d\n", median)
	}
}

// N: job size
// C: chunk read size
// M: number of workers

func main() {
	// If user did not give 5 arguments
	if len(os.Args) < 5 {
		log.Fatalf("Example of correct format: go run main.go 64KB 4KB cool_file.dat primes_config.txt")
	}

	// Starts the clock
	start := time.Now()

	// Declares the variable that stores job size
	var N int

	// Gets what the user put for the job size. If legal -> converts it to bytes
	switch os.Args[1] {
	case "1KB":
		N = 1000
	case "32KB":
		N = 32000
	case "64KB":
		N = 64000
	case "256KB":
		N = 256000
	case "1MB":
		N = 1000000
	case "64MB":
		N = 64000000
	default:
		log.Fatalf("Invalid N: use 1KB, 32KB, 64KB, 256KB, 1MB, or 64MB")
	}

	// Declares the variable that stores chunk read size
	var C int

	// Gets what the user put for the chunk read size. If legal -> converts it to bytes
	switch os.Args[2] {
	case "64B":
		C = 64
	case "1KB":
		C = 1000
	case "4KB":
		C = 4000
	case "8KB":
		C = 8000
	default:
		log.Fatalf("Invalid C: use 1KB, 32KB, 64KB, 256KB, 1MB, or 64MB")
	}

	// Stores data file
	dataFile := os.Args[3]
	// Stores configuration file
	configFile := os.Args[4]

	fmt.Printf("Running with N = %d, C = %d, Data File = %s, Configuration File = %s\n", N, C, dataFile, configFile)

	// Opening file
	file, err := os.Open(configFile)

	if err != nil {
		log.Fatal(err)
	}

	// Close file after main() finishes
	defer file.Close()

	// Scanner for the file: reads line by line
	scanner := bufio.NewScanner(file)

	// For storing host IP address, port number
	var dispatcherHost, dispatcherPort string
	var consolidatorHost, consolidatorPort string
	//var fileserverHost, fileserverPort string

	// Reads line by line
	for scanner.Scan() {
		// Gets the contents of each line: splits by whitespace
		parts := strings.Fields(scanner.Text())

		// Storing IP address, port number of Dispatcher, Consolidator, Fileserver
		switch parts[0] {
		case "dispatcher":
			dispatcherHost = parts[1]
			dispatcherPort = parts[2]
		case "consolidator":
			consolidatorHost = parts[1]
			consolidatorPort = parts[2]
			//case "fileserver":
			//fileserverHost = parts[1]
			//fileserverPort = parts[2]
		}
	}

	//fmt.Printf("Dispatcher: %s:%s, Consolidator: %s%s, Fileserver: %s:%s\n", dispatcherHost, dispatcherPort, consolidatorHost, consolidatorPort, fileserverHost, fileserverPort)

	// Build Dispatcher address
	dispatcherAddress := dispatcherHost + ":" + dispatcherPort

	// Gets file info
	fileInfo, err := os.Stat(dataFile)
	if err != nil {
		log.Fatalf("Failed to get file info: %v", err)
	}

	// The size of the file in bytes
	fileSize := fileInfo.Size()

	// This will store the total number of jobs created. I'm going to give this to consolidator so it knows when to close its result queue
	var totalNumJobs int64 = 0

	// Divide the file size by the size of a single job
	totalNumJobs = fileSize / int64(N)

	// If job size does not divide file evenly -> partial job -> increment total jobs by one
	if fileSize%int64(N) != 0 {
		totalNumJobs++
	}

	// Start Dispatcher server
	// Using goRoutine so Dispatcher doesn't block Consolidator
	dispatcherGrpcServer := startDispatcherServer(dataFile, N, dispatcherAddress)

	// Build Consolidator address
	consolidatorAddress := consolidatorHost + ":" + consolidatorPort

	// Start Consolidator server
	consolidator, consolidatorGrpcServer := startConsolidatorServer(consolidatorAddress, totalNumJobs)

	// Wait until consolidator signals it is done through the "done" channel
	<-consolidator.done

	// Gets total time elapsed from the start
	elapsed := time.Since(start)
	fmt.Printf("Total elapsed time (in milliseconds): %v\n", elapsed.Milliseconds())

	// Stop the Dispatcher gRPC server, but finish any requests already in progress
	dispatcherGrpcServer.GracefulStop()
	// Stop the Consolidator gRPC server, but finish any requests already in progress
	consolidatorGrpcServer.GracefulStop()

	log.Println("Consolidator and Dispatcher shut down.")

}
