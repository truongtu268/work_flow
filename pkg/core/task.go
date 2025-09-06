package core

import (
	"context"
	"errors"
	"time"
	"workflow/pkg/interfaces"
)

// Common errors
var (
	ErrNoExecutor = errors.New("no executor function provided")
)

// BaseTask provides a basic implementation of the Task interface
// Following DRY principle - common task functionality in one place
type BaseTask struct {
	id               string
	dependencies     []string
	canParallel      bool
	timeout          time.Duration
	retryPolicy      interfaces.RetryPolicy
	executor         TaskExecutor
	defaultNextSteps []interfaces.NextStep
	failurePolicy    *interfaces.FailurePolicy
}

// TaskExecutor defines the function signature for task execution logic
type TaskExecutor func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult

// NewBaseTask creates a new base task
func NewBaseTask(id string, executor TaskExecutor) *BaseTask {
	return &BaseTask{
		id:               id,
		dependencies:     make([]string, 0),
		canParallel:      true, // Default to parallel execution
		timeout:          30 * time.Second,
		defaultNextSteps: []interfaces.NextStep{},
		retryPolicy: interfaces.RetryPolicy{
			MaxRetries: 3,
			Delay:      1 * time.Second,
			Backoff:    interfaces.ExponentialBackoff,
		},
		executor: executor,
	}
}

// Execute runs the task with given context
func (t *BaseTask) Execute(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
	if t.executor == nil {
		return &interfaces.TaskResult{
			Status:    interfaces.TaskFailed,
			Error:     ErrNoExecutor,
			StartTime: time.Now(),
			EndTime:   time.Now(),
		}
	}
	
	return t.executor(ctx, execCtx)
}

// GetID returns unique identifier for this task
func (t *BaseTask) GetID() string {
	return t.id
}

// GetDependencies returns list of task IDs this task depends on
func (t *BaseTask) GetDependencies() []string {
	return t.dependencies
}

// CanRunParallel checks if this task can be executed in parallel with others
func (t *BaseTask) CanRunParallel() bool {
	return t.canParallel
}

// GetTimeout returns the maximum execution time for this task
func (t *BaseTask) GetTimeout() time.Duration {
	return t.timeout
}

// GetRetryPolicy returns the retry configuration for this task
func (t *BaseTask) GetRetryPolicy() interfaces.RetryPolicy {
	return t.retryPolicy
}

// SetDependencies sets the task dependencies
func (t *BaseTask) SetDependencies(dependencies []string) *BaseTask {
	t.dependencies = dependencies
	return t
}

// AddDependency adds a single dependency
func (t *BaseTask) AddDependency(taskID string) *BaseTask {
	t.dependencies = append(t.dependencies, taskID)
	return t
}

// SetCanParallel sets whether this task can run in parallel
func (t *BaseTask) SetCanParallel(canParallel bool) *BaseTask {
	t.canParallel = canParallel
	return t
}

// SetTimeout sets the task timeout
func (t *BaseTask) SetTimeout(timeout time.Duration) *BaseTask {
	t.timeout = timeout
	return t
}

// SetRetryPolicy sets the retry policy
func (t *BaseTask) SetRetryPolicy(policy interfaces.RetryPolicy) *BaseTask {
	t.retryPolicy = policy
	return t
}

// GetDefaultNextSteps returns the default next steps for this task
func (t *BaseTask) GetDefaultNextSteps() []interfaces.NextStep {
	return t.defaultNextSteps
}

// SetDefaultNextSteps sets the default next steps for this task
func (t *BaseTask) SetDefaultNextSteps(steps []interfaces.NextStep) {
	t.defaultNextSteps = steps
}

// AddNextStep adds a next step to the task
func (t *BaseTask) AddNextStep(step interfaces.NextStep) *BaseTask {
	t.defaultNextSteps = append(t.defaultNextSteps, step)
	return t
}

// GetFailurePolicy returns the failure handling policy for this task
func (t *BaseTask) GetFailurePolicy() *interfaces.FailurePolicy {
	return t.failurePolicy
}

// SetFailurePolicy sets the failure handling policy for this task
func (t *BaseTask) SetFailurePolicy(policy *interfaces.FailurePolicy) {
	t.failurePolicy = policy
}

// SimpleTask creates a simple task with just an ID and executor
func SimpleTask(id string, executor TaskExecutor) interfaces.Task {
	return NewBaseTask(id, executor)
}

// SequentialTask creates a task that must run sequentially
func SequentialTask(id string, executor TaskExecutor) interfaces.Task {
	return NewBaseTask(id, executor).SetCanParallel(false)
}

// DependentTask creates a task with dependencies
func DependentTask(id string, executor TaskExecutor, dependencies []string) interfaces.Task {
	return NewBaseTask(id, executor).SetDependencies(dependencies)
}

// TaskWithFailurePolicy creates a task with a specific failure policy
func TaskWithFailurePolicy(id string, executor TaskExecutor, policy *interfaces.FailurePolicy) interfaces.Task {
	task := NewBaseTask(id, executor)
	task.SetFailurePolicy(policy)
	return task
}

// JoinTask creates a task that waits for all parallel tasks to complete
func JoinTask(id string, executor TaskExecutor) interfaces.Task {
	task := NewBaseTask(id, executor)
	// Join tasks typically don't run in parallel themselves
	task.SetCanParallel(false)
	return task
}

// ParallelTaskGroup creates multiple tasks that can run in parallel
func ParallelTaskGroup(tasks ...interfaces.Task) []interfaces.Task {
	for _, task := range tasks {
		if baseTask, ok := task.(*BaseTask); ok {
			baseTask.SetCanParallel(true)
		}
	}
	return tasks
}

// TaskWithTimeout creates a task with a specific timeout
func TaskWithTimeout(id string, executor TaskExecutor, timeout time.Duration) interfaces.Task {
	return NewBaseTask(id, executor).SetTimeout(timeout)
}

// QuickTask creates a task with a short timeout (5 seconds)
func QuickTask(id string, executor TaskExecutor) interfaces.Task {
	return NewBaseTask(id, executor).SetTimeout(5 * time.Second)
}

// LongRunningTask creates a task with a long timeout (5 minutes)
func LongRunningTask(id string, executor TaskExecutor) interfaces.Task {
	return NewBaseTask(id, executor).SetTimeout(5 * time.Minute)
}

// TaskWithTimeoutAndFailurePolicy creates a task with both timeout and failure policy
func TaskWithTimeoutAndFailurePolicy(id string, executor TaskExecutor, timeout time.Duration, policy *interfaces.FailurePolicy) *BaseTask {
	task := NewBaseTask(id, executor)
	task.SetTimeout(timeout)
	task.SetFailurePolicy(policy)
	return task
}

// WorkflowWithTimeout creates a workflow with a specific timeout
func WorkflowWithTimeout(id string, timeout time.Duration) *WorkflowImpl {
	workflow := NewWorkflow(id)
	workflow.SetTimeout(timeout)
	return workflow
}

// QuickWorkflow creates a workflow with a short timeout (1 minute)
func QuickWorkflow(id string) *WorkflowImpl {
	return WorkflowWithTimeout(id, 1*time.Minute)
}

// LongRunningWorkflow creates a workflow with a long timeout (1 hour)
func LongRunningWorkflow(id string) *WorkflowImpl {
	return WorkflowWithTimeout(id, 1*time.Hour)
}

// BatchWorkflow creates a workflow optimized for batch processing (30 minutes)
func BatchWorkflow(id string) *WorkflowImpl {
	return WorkflowWithTimeout(id, 30*time.Minute)
}