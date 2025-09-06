package engine

import (
	"context"
	"errors"
	"fmt"
	"time"
	"workflow/pkg/interfaces"
)

// Common errors
var (
	ErrWorkerPoolNotRunning = errors.New("worker pool is not running")
	ErrWorkerPoolQueueFull  = errors.New("worker pool queue is full")
	ErrTaskTimeout          = errors.New("task execution timeout")
	ErrWorkerStopped        = errors.New("worker has been stopped")
)

// Worker represents a single worker in the worker pool
type Worker struct {
	id          int
	taskQueue   <-chan *TaskJob
	taskTimeout time.Duration
	isRunning   bool
}

// NewWorker creates a new worker
func NewWorker(id int, taskQueue <-chan *TaskJob, taskTimeout time.Duration) *Worker {
	return &Worker{
		id:          id,
		taskQueue:   taskQueue,
		taskTimeout: taskTimeout,
	}
}

// Start starts the worker to process tasks
func (w *Worker) Start(ctx context.Context) {
	w.isRunning = true
	defer func() {
		w.isRunning = false
	}()
	
	for {
		select {
		case job, ok := <-w.taskQueue:
			if !ok {
				// Task queue closed, worker should stop
				return
			}
			w.processTask(job)
			
		case <-ctx.Done():
			// Context cancelled, worker should stop
			return
		}
	}
}

// processTask processes a single task with timeout handling
func (w *Worker) processTask(job *TaskJob) {
	defer func() {
		if r := recover(); r != nil {
			// Handle panic in task execution
			result := &interfaces.TaskResult{
				Status:    interfaces.TaskFailed,
				Error:     fmt.Errorf("task panicked: %v", r),
				StartTime: time.Now(),
				EndTime:   time.Now(),
			}
			select {
			case job.ResultChan <- result:
			default:
				// Result channel might be closed
			}
		}
	}()
	
	// Use task-specific timeout if available, otherwise use worker pool default
	taskTimeout := w.taskTimeout
	if job.Task.GetTimeout() > 0 {
		taskTimeout = job.Task.GetTimeout()
	}
	
	// Create context with timeout for task execution
	taskCtx, cancel := context.WithTimeout(job.Ctx, taskTimeout)
	defer cancel()
	
	// Execute task in a goroutine to handle timeout
	resultChan := make(chan *interfaces.TaskResult, 1)
	go func() {
		startTime := time.Now()
		result := job.Task.Execute(taskCtx, job.ExecCtx)
		if result == nil {
			result = &interfaces.TaskResult{
				Status: interfaces.TaskFailed,
				Error:  errors.New("task returned nil result"),
			}
		}
		
		// Set timing information if not already set
		if result.StartTime.IsZero() {
			result.StartTime = startTime
		}
		if result.EndTime.IsZero() {
			result.EndTime = time.Now()
		}
		
		select {
		case resultChan <- result:
		case <-taskCtx.Done():
			// Task context cancelled, don't send result
		}
	}()
	
	// Wait for task completion or timeout
	select {
	case result := <-resultChan:
		// Task completed successfully or with error
		select {
		case job.ResultChan <- result:
		default:
			// Result channel might be closed
		}
		
	case <-taskCtx.Done():
		// Task timed out or context cancelled
		var err error
		var status interfaces.TaskStatus
		
		if errors.Is(taskCtx.Err(), context.DeadlineExceeded) {
			err = ErrTaskTimeout
			status = interfaces.TaskFailed
		} else {
			err = taskCtx.Err()
			status = interfaces.TaskCancelled
		}
		
		result := &interfaces.TaskResult{
			Status:    status,
			Error:     err,
			StartTime: time.Now(),
			EndTime:   time.Now(),
		}
		
		select {
		case job.ResultChan <- result:
		default:
			// Result channel might be closed
		}
	}
}

// GetID returns the worker ID
func (w *Worker) GetID() int {
	return w.id
}

// IsRunning returns whether the worker is currently running
func (w *Worker) IsRunning() bool {
	return w.isRunning
}