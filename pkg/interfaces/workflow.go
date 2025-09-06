package interfaces

import (
	"context"
	"time"
)

// ExecutionMode defines how tasks should be executed
type ExecutionMode int

const (
	Sequential ExecutionMode = iota // Execute tasks one by one
	Parallel                        // Execute all tasks in parallel
	Mixed                           // Execute based on dependencies and parallel flags
)

// WorkflowStatus represents the current state of workflow execution
type WorkflowStatus int

const (
	WorkflowPending WorkflowStatus = iota
	WorkflowRunning
	WorkflowCompleted
	WorkflowFailed
	WorkflowCancelled
)

func (s WorkflowStatus) String() string {
	switch s {
	case WorkflowPending:
		return "pending"
	case WorkflowRunning:
		return "running"
	case WorkflowCompleted:
		return "completed"
	case WorkflowFailed:
		return "failed"
	case WorkflowCancelled:
		return "cancelled"
	default:
		return "unknown"
	}
}

// WorkflowResult represents the result of workflow execution
type WorkflowResult struct {
	Status      WorkflowStatus
	TaskResults map[string]*TaskResult
	StartTime   time.Time
	EndTime     time.Time
	Error       error
}

// IsSuccess checks if the workflow completed successfully
func (r *WorkflowResult) IsSuccess() bool {
	return r.Status == WorkflowCompleted
}

// Duration returns the total execution duration
func (r *WorkflowResult) Duration() time.Duration {
	return r.EndTime.Sub(r.StartTime)
}

// Workflow interface defines a collection of tasks with execution logic
type Workflow interface {
	// GetID returns unique identifier for this workflow
	GetID() string
	
	// GetTasks returns all tasks in the workflow
	GetTasks() []Task
	
	// AddTask adds a task to the workflow
	AddTask(task Task) error
	
	// RemoveTask removes a task from the workflow
	RemoveTask(taskID string) error
	
	// GetExecutionMode returns the execution mode for this workflow
	GetExecutionMode() ExecutionMode
	
	// SetExecutionMode sets the execution mode
	SetExecutionMode(mode ExecutionMode)
	
	// GetTimeout returns the maximum execution time for the entire workflow
	GetTimeout() time.Duration
	
	// SetTimeout sets the maximum execution time for the entire workflow
	SetTimeout(timeout time.Duration)
	
	// Validate validates the workflow structure and dependencies
	Validate() error
}

// WorkflowEngine interface for executing workflows
// Follows Single Responsibility Principle - only handles workflow execution
type WorkflowEngine interface {
	// Execute runs the workflow with given context
	Execute(ctx context.Context, workflow Workflow, execCtx ExecutionContext) *WorkflowResult
	
	// ExecuteAsync runs the workflow asynchronously
	ExecuteAsync(ctx context.Context, workflow Workflow, execCtx ExecutionContext) <-chan *WorkflowResult
	
	// Cancel cancels a running workflow
	Cancel(workflowID string) error
	
	// GetStatus returns the current status of a workflow
	GetStatus(workflowID string) (WorkflowStatus, error)
	
	// SetWorkerPoolSize sets the number of workers for parallel execution
	SetWorkerPoolSize(size int)
	
	// GetWorkerPoolSize returns the current worker pool size
	GetWorkerPoolSize() int
}

// TaskDefinition represents a task with its configuration in the workflow
type TaskDefinition struct {
	Task         Task
	Dependencies []string
	NextSteps    []NextStep
	Condition    func(ExecutionContext) bool // Optional condition for task execution
}

// WorkflowBuilder provides a fluent API for building workflows
type WorkflowBuilder interface {
	// NewWorkflow creates a new workflow with the given ID
	NewWorkflow(id string) WorkflowBuilder

	// SetExecutionMode sets the execution mode for the workflow
	SetExecutionMode(mode ExecutionMode) WorkflowBuilder

	// AddTask adds a task with optional configuration
	AddTask(task Task, options ...TaskOption) WorkflowBuilder

	// Build creates the workflow
	Build() (Workflow, error)

	// Reset clears the builder state
	Reset() WorkflowBuilder

	// GetErrors returns any validation errors
	GetErrors() []error
}

// TaskOption represents configuration options for adding tasks
type TaskOption func(*TaskDefinition)

// WithDependencies sets dependencies for a task
func WithDependencies(dependencies ...string) TaskOption {
	return func(td *TaskDefinition) {
		td.Dependencies = dependencies
	}
}

// WithNextSteps sets the next steps for a task
func WithNextSteps(steps ...NextStep) TaskOption {
	return func(td *TaskDefinition) {
		td.NextSteps = steps
	}
}

// WithCondition sets a condition for task execution
func WithCondition(condition func(ExecutionContext) bool) TaskOption {
	return func(td *TaskDefinition) {
		td.Condition = condition
	}
}

// WithParallelNext creates a next step that runs in parallel
func WithParallelNext(taskID string) NextStep {
	return NextStep{
		TaskID:     taskID,
		IsParallel: true,
	}
}

// WithSequentialNext creates a next step that runs sequentially
func WithSequentialNext(taskID string) NextStep {
	return NextStep{
		TaskID:     taskID,
		IsParallel: false,
	}
}

// WithConditionalNext creates a conditional next step
func WithConditionalNext(taskID string, condition func(*TaskResult, ExecutionContext) bool, parallel bool) NextStep {
	return NextStep{
		TaskID:     taskID,
		Condition:  condition,
		IsParallel: parallel,
	}
}

// WorkerPool interface for managing concurrent task execution
type WorkerPool interface {
	// Start starts the worker pool
	Start(ctx context.Context)
	
	// Stop stops the worker pool
	Stop()
	
	// Submit submits a task for execution
	Submit(task Task, execCtx ExecutionContext) <-chan *TaskResult
	
	// SubmitBatch submits multiple tasks for execution
	SubmitBatch(tasks []Task, execCtx ExecutionContext) <-chan map[string]*TaskResult
	
	// GetWorkerCount returns the number of workers
	GetWorkerCount() int
	
	// GetQueueSize returns the current queue size
	GetQueueSize() int
	
	// IsRunning checks if the worker pool is running
	IsRunning() bool
}