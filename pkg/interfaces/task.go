package interfaces

import (
	"context"
	"time"
)

// TaskStatus represents the current state of a task
type TaskStatus int

const (
	TaskPending TaskStatus = iota
	TaskRunning
	TaskCompleted
	TaskFailed
	TaskCancelled
)

func (s TaskStatus) String() string {
	switch s {
	case TaskPending:
		return "pending"
	case TaskRunning:
		return "running"
	case TaskCompleted:
		return "completed"
	case TaskFailed:
		return "failed"
	case TaskCancelled:
		return "cancelled"
	default:
		return "unknown"
	}
}

// NextStep represents a conditional next step in workflow execution
type NextStep struct {
	TaskID    string
	Condition func(result *TaskResult, ctx ExecutionContext) bool // Optional condition
	IsParallel bool // Whether this next step can run in parallel with others
	IsJoinStep bool // Whether this step waits for all parallel tasks to complete
}

// FailureAction defines what to do when a task fails
type FailureAction int

const (
	FailureActionRetry FailureAction = iota
	FailureActionFail  // Fail immediately and end workflow
	FailureActionIgnore // Continue workflow despite failure
)

// FailurePolicy defines how to handle task failures
type FailurePolicy struct {
	Action     FailureAction
	MaxRetries int
	RetryDelay time.Duration
	OnFailure  []NextStep // Next steps to execute on failure
}

// // TaskResult represents the result of task execution
type TaskResult struct {
	Status        TaskStatus
	Data          interface{}
	Error         error
	NextSteps     []NextStep // Dynamic next steps based on execution result
	StartTime     time.Time
	EndTime       time.Time
	RetryCount    int        // Number of retries attempted
	FailurePolicy *FailurePolicy // How to handle failures
}

// GetNextTasks returns the IDs of next tasks to execute
func (tr *TaskResult) GetNextTasks() []string {
	nextTaskIDs := make([]string, 0, len(tr.NextSteps))
	for _, step := range tr.NextSteps {
		nextTaskIDs = append(nextTaskIDs, step.TaskID)
	}
	return nextTaskIDs
}

// IsFailure checks if the task execution failed
func (tr *TaskResult) IsFailure() bool {
	return tr.Status == TaskFailed
}

// IsSuccess checks if the task execution succeeded
func (r *TaskResult) IsSuccess() bool {
	return r.Status == TaskCompleted
}

// ShouldRetry checks if the task should be retried based on failure policy
func (tr *TaskResult) ShouldRetry() bool {
	if tr.FailurePolicy == nil || tr.Status != TaskFailed {
		return false
	}
	return tr.FailurePolicy.Action == FailureActionRetry && tr.RetryCount < tr.FailurePolicy.MaxRetries
}

// ShouldFailWorkflow checks if the workflow should fail immediately
func (tr *TaskResult) ShouldFailWorkflow() bool {
	if tr.FailurePolicy == nil || tr.Status != TaskFailed {
		return false
	}
	return tr.FailurePolicy.Action == FailureActionFail
}

// GetFailureNextSteps returns next steps to execute on failure
func (tr *TaskResult) GetFailureNextSteps() []NextStep {
	if tr.FailurePolicy == nil {
		return nil
	}
	return tr.FailurePolicy.OnFailure
}

// Task interface defines the contract for all tasks in the workflow system
// Follows Single Responsibility Principle - each task has one clear purpose
type Task interface {
	// Execute runs the task with given context
	Execute(ctx context.Context, execCtx ExecutionContext) *TaskResult
	
	// GetID returns unique identifier for this task
	GetID() string
	
	// GetDependencies returns list of task IDs this task depends on
	GetDependencies() []string
	
	// CanRunParallel checks if this task can be executed in parallel with others
	CanRunParallel() bool
	
	// GetTimeout returns the maximum execution time for this task
	GetTimeout() time.Duration
	
	// GetRetryPolicy returns the retry configuration for this task
	GetRetryPolicy() RetryPolicy
	
	// GetDefaultNextSteps returns the default next steps (happy path)
	GetDefaultNextSteps() []NextStep
	
	// SetDefaultNextSteps sets the default next steps for this task
	SetDefaultNextSteps(steps []NextStep)
	
	// GetFailurePolicy returns the failure handling policy for this task
	GetFailurePolicy() *FailurePolicy
	
	// SetFailurePolicy sets the failure handling policy for this task
	SetFailurePolicy(policy *FailurePolicy)
}

// TaskValidator interface for task validation
// Follows Single Responsibility Principle - only handles validation
type TaskValidator interface {
	// Validate checks if task can be executed in given context
	Validate(task Task, execCtx ExecutionContext) error
}

// RetryPolicy defines retry behavior for failed tasks
type RetryPolicy struct {
	MaxRetries int
	Delay      time.Duration
	Backoff    BackoffStrategy
}

// BackoffStrategy defines how retry delays are calculated
type BackoffStrategy int

const (
	FixedDelay BackoffStrategy = iota
	ExponentialBackoff
	LinearBackoff
)