package engine

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
	"workflow/pkg/interfaces"
)

// WorkerPoolConfig holds configuration for the worker pool
type WorkerPoolConfig struct {
	WorkerCount   int
	QueueSize     int
	TaskTimeout   time.Duration
	ShutdownDelay time.Duration
}

// DefaultWorkerPoolConfig returns default configuration
func DefaultWorkerPoolConfig() *WorkerPoolConfig {
	return &WorkerPoolConfig{
		WorkerCount:   10,
		QueueSize:     100,
		TaskTimeout:   30 * time.Second,
		ShutdownDelay: 5 * time.Second,
	}
}

// TaskJob represents a task to be executed by workers
type TaskJob struct {
	Task       interfaces.Task
	ExecCtx    interfaces.ExecutionContext
	ResultChan chan *interfaces.TaskResult
	Ctx        context.Context
}

// WorkerPool implements the WorkerPool interface using Go concurrency patterns
type WorkerPool struct {
	config      *WorkerPoolConfig
	workers     []*Worker
	taskQueue   chan *TaskJob
	wg          sync.WaitGroup
	mu          sync.RWMutex
	isRunning   int32
	ctx         context.Context
	cancel      context.CancelFunc
	queueSize   int32
}

// NewWorkerPool creates a new worker pool with given configuration
func NewWorkerPool(config *WorkerPoolConfig) *WorkerPool {
	if config == nil {
		config = DefaultWorkerPoolConfig()
	}
	
	return &WorkerPool{
		config:    config,
		taskQueue: make(chan *TaskJob, config.QueueSize),
		workers:   make([]*Worker, config.WorkerCount),
	}
}

// Start starts the worker pool
func (wp *WorkerPool) Start(ctx context.Context) {
	wp.mu.Lock()
	defer wp.mu.Unlock()
	
	if atomic.LoadInt32(&wp.isRunning) == 1 {
		return // Already running
	}
	
	wp.ctx, wp.cancel = context.WithCancel(ctx)
	
	// Start workers
	for i := 0; i < wp.config.WorkerCount; i++ {
		worker := NewWorker(i, wp.taskQueue, wp.config.TaskTimeout)
		wp.workers[i] = worker
		wp.wg.Add(1)
		go func(w *Worker) {
			defer wp.wg.Done()
			w.Start(wp.ctx)
		}(worker)
	}
	
	atomic.StoreInt32(&wp.isRunning, 1)
}

// Stop stops the worker pool gracefully
func (wp *WorkerPool) Stop() {
	wp.mu.Lock()
	defer wp.mu.Unlock()
	
	if atomic.LoadInt32(&wp.isRunning) == 0 {
		return // Already stopped
	}
	
	// Cancel context to signal workers to stop
	if wp.cancel != nil {
		wp.cancel()
	}
	
	// Close task queue
	close(wp.taskQueue)
	
	// Wait for workers to finish with timeout
	done := make(chan struct{})
	go func() {
		wp.wg.Wait()
		close(done)
	}()
	
	select {
	case <-done:
		// All workers finished gracefully
	case <-time.After(wp.config.ShutdownDelay):
		// Timeout reached, force shutdown
	}
	
	atomic.StoreInt32(&wp.isRunning, 0)
}

// Submit submits a task for execution
func (wp *WorkerPool) Submit(task interfaces.Task, execCtx interfaces.ExecutionContext) <-chan *interfaces.TaskResult {
	resultChan := make(chan *interfaces.TaskResult, 1)
	
	if atomic.LoadInt32(&wp.isRunning) == 0 {
		// Worker pool is not running
		go func() {
			resultChan <- &interfaces.TaskResult{
				Status: interfaces.TaskFailed,
				Error:  ErrWorkerPoolNotRunning,
			}
		}()
		return resultChan
	}
	
	job := &TaskJob{
		Task:       task,
		ExecCtx:    execCtx,
		ResultChan: resultChan,
		Ctx:        wp.ctx,
	}
	
	select {
	case wp.taskQueue <- job:
		atomic.AddInt32(&wp.queueSize, 1)
	case <-wp.ctx.Done():
		// Context cancelled
		go func() {
			resultChan <- &interfaces.TaskResult{
				Status: interfaces.TaskCancelled,
				Error:  wp.ctx.Err(),
			}
		}()
	default:
		// Queue is full
		go func() {
			resultChan <- &interfaces.TaskResult{
				Status: interfaces.TaskFailed,
				Error:  ErrWorkerPoolQueueFull,
			}
		}()
	}
	
	return resultChan
}

// SubmitBatch submits multiple tasks for execution
func (wp *WorkerPool) SubmitBatch(tasks []interfaces.Task, execCtx interfaces.ExecutionContext) <-chan map[string]*interfaces.TaskResult {
	resultChan := make(chan map[string]*interfaces.TaskResult, 1)
	
	go func() {
		results := make(map[string]*interfaces.TaskResult)
		var wg sync.WaitGroup
		var mu sync.Mutex
		
		for _, task := range tasks {
			wg.Add(1)
			go func(t interfaces.Task) {
				defer wg.Done()
				taskResultChan := wp.Submit(t, execCtx)
				result := <-taskResultChan
				
				mu.Lock()
				results[t.GetID()] = result
				mu.Unlock()
			}(task)
		}
		
		wg.Wait()
		resultChan <- results
	}()
	
	return resultChan
}

// GetWorkerCount returns the number of workers
func (wp *WorkerPool) GetWorkerCount() int {
	return wp.config.WorkerCount
}

// GetQueueSize returns the current queue size
func (wp *WorkerPool) GetQueueSize() int {
	return int(atomic.LoadInt32(&wp.queueSize))
}

// IsRunning checks if the worker pool is running
func (wp *WorkerPool) IsRunning() bool {
	return atomic.LoadInt32(&wp.isRunning) == 1
}