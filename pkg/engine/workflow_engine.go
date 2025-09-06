package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
	"workflow/pkg/interfaces"
)

// WorkflowEngineImpl implements the WorkflowEngine interface
type WorkflowEngineImpl struct {
	workerPool     interfaces.WorkerPool
	runningFlows   map[string]*runningWorkflow
	mu             sync.RWMutex
	validator      interfaces.TaskValidator
	contextFactory interfaces.ContextFactory
	joinTrackers   map[string]*joinStepTracker // tracks join steps by workflow ID
	joinMutex      sync.RWMutex
}

// runningWorkflow tracks a workflow execution
type runningWorkflow struct {
	workflow   interfaces.Workflow
	status     interfaces.WorkflowStatus
	result     *interfaces.WorkflowResult
	cancelFunc context.CancelFunc
	startTime  time.Time
}

// joinStepTracker tracks parallel tasks for join steps
type joinStepTracker struct {
	joinTaskID      string
	parallelTasks   map[string]bool // tasks that need to complete before join
	completedTasks  map[string]bool // tasks that have completed
	mu              sync.RWMutex
}

// newJoinStepTracker creates a new join step tracker
func newJoinStepTracker(joinTaskID string, parallelTasks []string) *joinStepTracker {
	tracker := &joinStepTracker{
		joinTaskID:     joinTaskID,
		parallelTasks:  make(map[string]bool),
		completedTasks: make(map[string]bool),
	}
	for _, taskID := range parallelTasks {
		tracker.parallelTasks[taskID] = true
	}
	return tracker
}

// markTaskCompleted marks a task as completed and returns true if all parallel tasks are done
func (jst *joinStepTracker) markTaskCompleted(taskID string) bool {
	jst.mu.Lock()
	defer jst.mu.Unlock()
	
	if jst.parallelTasks[taskID] {
		jst.completedTasks[taskID] = true
	}
	
	// Check if all parallel tasks are completed
	return len(jst.completedTasks) == len(jst.parallelTasks)
}

// isReadyToExecute checks if the join step is ready to execute
func (jst *joinStepTracker) isReadyToExecute() bool {
	jst.mu.RLock()
	defer jst.mu.RUnlock()
	return len(jst.completedTasks) == len(jst.parallelTasks)
}

// NewWorkflowEngine creates a new workflow engine
func NewWorkflowEngine(workerPool interfaces.WorkerPool, validator interfaces.TaskValidator, contextFactory interfaces.ContextFactory) *WorkflowEngineImpl {
	return &WorkflowEngineImpl{
		workerPool:     workerPool,
		runningFlows:   make(map[string]*runningWorkflow),
		validator:      validator,
		contextFactory: contextFactory,
		joinTrackers:   make(map[string]*joinStepTracker),
	}
}

// Execute runs the workflow synchronously
func (we *WorkflowEngineImpl) Execute(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) *interfaces.WorkflowResult {
	resultChan := we.ExecuteAsync(ctx, workflow, execCtx)
	return <-resultChan
}

// ExecuteAsync runs the workflow asynchronously
func (we *WorkflowEngineImpl) ExecuteAsync(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) <-chan *interfaces.WorkflowResult {
	resultChan := make(chan *interfaces.WorkflowResult, 1)
	
	go func() {
		defer close(resultChan)
		
		// Validate workflow
		if err := workflow.Validate(); err != nil {
			resultChan <- &interfaces.WorkflowResult{
				Status:    interfaces.WorkflowFailed,
				Error:     fmt.Errorf("workflow validation failed: %w", err),
				StartTime: time.Now(),
				EndTime:   time.Now(),
			}
			return
		}
		
		// Create context with workflow timeout
		workflowCtx, cancel := context.WithTimeout(ctx, workflow.GetTimeout())
		defer cancel()
		
		// Register running workflow
		running := &runningWorkflow{
			workflow:   workflow,
			status:     interfaces.WorkflowRunning,
			cancelFunc: cancel,
			startTime:  time.Now(),
		}
		
		we.mu.Lock()
		we.runningFlows[workflow.GetID()] = running
		we.mu.Unlock()
		
		defer func() {
			we.mu.Lock()
			delete(we.runningFlows, workflow.GetID())
			we.mu.Unlock()
		}()
		
		// Execute workflow based on execution mode
		var result *interfaces.WorkflowResult
		switch workflow.GetExecutionMode() {
		case interfaces.Sequential:
			result = we.executeSequential(workflowCtx, workflow, execCtx)
		case interfaces.Parallel:
			result = we.executeParallel(workflowCtx, workflow, execCtx)
		case interfaces.Mixed:
			result = we.executeMixed(workflowCtx, workflow, execCtx)
		default:
			result = &interfaces.WorkflowResult{
				Status: interfaces.WorkflowFailed,
				Error:  fmt.Errorf("unsupported execution mode: %v", workflow.GetExecutionMode()),
			}
		}
		
		// Update running workflow result
		running.result = result
		running.status = result.Status
		
		resultChan <- result
	}()
	
	return resultChan
}

// executeSequential executes tasks one by one following dynamic paths
func (we *WorkflowEngineImpl) executeSequential(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) *interfaces.WorkflowResult {
	startTime := time.Now()
	taskResults := make(map[string]*interfaces.TaskResult)
	executedTasks := make(map[string]bool)
	
	// Find starting tasks (tasks with no dependencies)
	startingTasks := we.findStartingTasks(workflow.GetTasks())
	if len(startingTasks) == 0 {
		return &interfaces.WorkflowResult{
			Status:    interfaces.WorkflowFailed,
			StartTime: startTime,
			EndTime:   time.Now(),
			Error:     errors.New("no starting tasks found"),
		}
	}
	
	// Execute starting task and follow dynamic path
	for _, startTask := range startingTasks {
		if err := we.executeDynamicPath(ctx, startTask, workflow.GetTasks(), taskResults, executedTasks, execCtx, startTime); err != nil {
			return &interfaces.WorkflowResult{
				Status:      interfaces.WorkflowFailed,
				TaskResults: taskResults,
				StartTime:   startTime,
				EndTime:     time.Now(),
				Error:       err,
			}
		}
	}
	
	return &interfaces.WorkflowResult{
		Status:      interfaces.WorkflowCompleted,
		TaskResults: taskResults,
		StartTime:   startTime,
		EndTime:     time.Now(),
	}
}

// executeParallel executes tasks in parallel following dynamic paths
func (we *WorkflowEngineImpl) executeParallel(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) *interfaces.WorkflowResult {
	startTime := time.Now()
	tasks := workflow.GetTasks()
	taskResults := make(map[string]*interfaces.TaskResult)
	executedTasks := make(map[string]bool)
	resultsMutex := sync.RWMutex{}
	executedMutex := sync.RWMutex{}
	
	// Find starting tasks
	startingTasks := we.findStartingTasks(tasks)
	if len(startingTasks) == 0 {
		return &interfaces.WorkflowResult{
			Status:    interfaces.WorkflowFailed,
			StartTime: startTime,
			EndTime:   time.Now(),
			Error:     errors.New("no starting tasks found"),
		}
	}
	
	// Execute starting tasks in parallel
	var wg sync.WaitGroup
	errorChan := make(chan error, len(tasks))
	
	for _, startTask := range startingTasks {
		wg.Add(1)
		go func(task interfaces.Task) {
			defer wg.Done()
			if err := we.executeDynamicPathParallel(ctx, task, tasks, taskResults, executedTasks, &resultsMutex, &executedMutex, execCtx, &wg, errorChan, startTime); err != nil {
				errorChan <- err
			}
		}(startTask)
	}
	
	wg.Wait()
	close(errorChan)
	
	// Check for errors
	for err := range errorChan {
		if err != nil {
			return &interfaces.WorkflowResult{
				Status:      interfaces.WorkflowFailed,
				TaskResults: taskResults,
				StartTime:   startTime,
				EndTime:     time.Now(),
				Error:       err,
			}
		}
	}
	
	return &interfaces.WorkflowResult{
		Status:      interfaces.WorkflowCompleted,
		TaskResults: taskResults,
		StartTime:   startTime,
		EndTime:     time.Now(),
	}
}

// executeMixed executes tasks based on dependencies and parallel flags
func (we *WorkflowEngineImpl) executeMixed(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) *interfaces.WorkflowResult {
	startTime := time.Now()
	tasks := workflow.GetTasks()
	taskResults := make(map[string]*interfaces.TaskResult)
	completedTasks := make(map[string]bool)
	
	// Build dependency graph
	dependencyGraph := we.buildDependencyGraph(tasks)
	
	for len(completedTasks) < len(tasks) {
		select {
		case <-ctx.Done():
			return &interfaces.WorkflowResult{
				Status:      interfaces.WorkflowCancelled,
				TaskResults: taskResults,
				StartTime:   startTime,
				EndTime:     time.Now(),
				Error:       ctx.Err(),
			}
		default:
		}
		
		// Find tasks that can be executed (dependencies satisfied)
		executableTasks := we.findExecutableTasks(tasks, dependencyGraph, completedTasks)
		if len(executableTasks) == 0 {
			return &interfaces.WorkflowResult{
				Status:      interfaces.WorkflowFailed,
				TaskResults: taskResults,
				StartTime:   startTime,
				EndTime:     time.Now(),
				Error:       errors.New("circular dependency detected or no executable tasks"),
			}
		}
		
		// Separate parallel and sequential tasks
		parallelTasks := make([]interfaces.Task, 0)
		sequentialTasks := make([]interfaces.Task, 0)
		
		for _, task := range executableTasks {
			if task.CanRunParallel() {
				parallelTasks = append(parallelTasks, task)
			} else {
				sequentialTasks = append(sequentialTasks, task)
			}
		}
		
		// Execute parallel tasks first
		if len(parallelTasks) > 0 {
			resultChan := we.workerPool.SubmitBatch(parallelTasks, execCtx)
			batchResults := <-resultChan
			
			for taskID, result := range batchResults {
				taskResults[taskID] = result
				if result.IsSuccess() {
					completedTasks[taskID] = true
				} else {
					return &interfaces.WorkflowResult{
						Status:      interfaces.WorkflowFailed,
						TaskResults: taskResults,
						StartTime:   startTime,
						EndTime:     time.Now(),
						Error:       fmt.Errorf("task %s failed: %w", taskID, result.Error),
					}
				}
			}
		}
		
		// Execute sequential tasks one by one
		for _, task := range sequentialTasks {
			resultChan := we.workerPool.Submit(task, execCtx)
			result := <-resultChan
			taskResults[task.GetID()] = result
			
			if result.IsSuccess() {
				completedTasks[task.GetID()] = true
			} else {
				return &interfaces.WorkflowResult{
					Status:      interfaces.WorkflowFailed,
					TaskResults: taskResults,
					StartTime:   startTime,
					EndTime:     time.Now(),
					Error:       fmt.Errorf("task %s failed: %w", task.GetID(), result.Error),
				}
			}
		}
	}
	
	return &interfaces.WorkflowResult{
		Status:      interfaces.WorkflowCompleted,
		TaskResults: taskResults,
		StartTime:   startTime,
		EndTime:     time.Now(),
	}
}

// buildDependencyGraph builds a map of task dependencies
func (we *WorkflowEngineImpl) buildDependencyGraph(tasks []interfaces.Task) map[string][]string {
	graph := make(map[string][]string)
	for _, task := range tasks {
		graph[task.GetID()] = task.GetDependencies()
	}
	return graph
}

// findExecutableTasks finds tasks that can be executed (all dependencies satisfied)
func (we *WorkflowEngineImpl) findExecutableTasks(tasks []interfaces.Task, dependencyGraph map[string][]string, completedTasks map[string]bool) []interfaces.Task {
	executable := make([]interfaces.Task, 0)
	
	for _, task := range tasks {
		taskID := task.GetID()
		
		// Skip if already completed
		if completedTasks[taskID] {
			continue
		}
		
		// Check if all dependencies are satisfied
		dependencies := dependencyGraph[taskID]
		allSatisfied := true
		
		for _, depID := range dependencies {
			if !completedTasks[depID] {
				allSatisfied = false
				break
			}
		}
		
		if allSatisfied {
			executable = append(executable, task)
		}
	}
	
	return executable
}

// Cancel cancels a running workflow
func (we *WorkflowEngineImpl) Cancel(workflowID string) error {
	we.mu.RLock()
	running, exists := we.runningFlows[workflowID]
	we.mu.RUnlock()
	
	if !exists {
		return fmt.Errorf("workflow %s not found or not running", workflowID)
	}
	
	running.cancelFunc()
	return nil
}

// GetStatus returns the current status of a workflow
func (we *WorkflowEngineImpl) GetStatus(workflowID string) (interfaces.WorkflowStatus, error) {
	we.mu.RLock()
	running, exists := we.runningFlows[workflowID]
	we.mu.RUnlock()
	
	if !exists {
		return interfaces.WorkflowPending, fmt.Errorf("workflow %s not found", workflowID)
	}
	
	return running.status, nil
}

// SetWorkerPoolSize sets the number of workers for parallel execution
func (we *WorkflowEngineImpl) SetWorkerPoolSize(size int) {
	// This would require stopping and restarting the worker pool
	// For now, we'll just note that this is a limitation
	// In a production system, you might want to implement dynamic worker pool resizing
}

// GetWorkerPoolSize returns the current worker pool size
func (we *WorkflowEngineImpl) GetWorkerPoolSize() int {
	return we.workerPool.GetWorkerCount()
}

// findStartingTasks finds tasks that have no dependencies
func (we *WorkflowEngineImpl) findStartingTasks(tasks []interfaces.Task) []interfaces.Task {
	startingTasks := make([]interfaces.Task, 0)
	for _, task := range tasks {
		if len(task.GetDependencies()) == 0 {
			startingTasks = append(startingTasks, task)
		}
	}
	return startingTasks
}

// executeDynamicPath executes a task and follows its dynamic next steps
func (we *WorkflowEngineImpl) executeDynamicPath(ctx context.Context, task interfaces.Task, allTasks []interfaces.Task, taskResults map[string]*interfaces.TaskResult, executedTasks map[string]bool, execCtx interfaces.ExecutionContext, startTime time.Time) error {
	// Skip if already executed
	if executedTasks[task.GetID()] {
		return nil
	}
	
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	
	// Validate task if validator is provided
	if we.validator != nil {
		if err := we.validator.Validate(task, execCtx); err != nil {
			return fmt.Errorf("task %s validation failed: %w", task.GetID(), err)
		}
	}
	
	// Execute task with retry logic
	var result *interfaces.TaskResult
	retryCount := 0
	maxRetries := 0
	
	// Get failure policy if available
	if task.GetFailurePolicy() != nil {
		maxRetries = task.GetFailurePolicy().MaxRetries
	}
	
	for {
		// Execute task
		resultChan := we.workerPool.Submit(task, execCtx)
		result = <-resultChan
		result.RetryCount = retryCount
		
		// If task succeeded, break
		if !result.IsFailure() {
			break
		}
		
		// Handle failure based on policy
		if result.ShouldRetry() && retryCount < maxRetries {
			retryCount++
			continue
		}
		
		// If should fail workflow immediately
		if result.ShouldFailWorkflow() {
			taskResults[task.GetID()] = result
			executedTasks[task.GetID()] = true
			return fmt.Errorf("task %s failed and workflow should terminate: %w", task.GetID(), result.Error)
		}
		
		// Handle failure next steps
		failureNextSteps := result.GetFailureNextSteps()
		if len(failureNextSteps) > 0 {
			// Execute failure handling tasks
			for _, nextStep := range failureNextSteps {
				var nextTask interfaces.Task
				for _, t := range allTasks {
					if t.GetID() == nextStep.TaskID {
						nextTask = t
						break
					}
				}
				
				if nextTask != nil {
					if err := we.executeDynamicPath(ctx, nextTask, allTasks, taskResults, executedTasks, execCtx, startTime); err != nil {
						return err
					}
				}
			}
			taskResults[task.GetID()] = result
			executedTasks[task.GetID()] = true
			return nil
		}
		
		// No retry and no failure handling, fail the workflow
		break
	}
	
	taskResults[task.GetID()] = result
	executedTasks[task.GetID()] = true
	
	// Check if task failed after all retries
	if result.IsFailure() {
		return fmt.Errorf("task %s failed: %w", task.GetID(), result.Error)
	}
	
	// Get next tasks dynamically from task result
	nextTaskIDs := result.GetNextTasks()
	for _, nextTaskID := range nextTaskIDs {
		// Find the next task
		var nextTask interfaces.Task
		for _, t := range allTasks {
			if t.GetID() == nextTaskID {
				nextTask = t
				break
			}
		}
		
		if nextTask != nil {
			if err := we.executeDynamicPath(ctx, nextTask, allTasks, taskResults, executedTasks, execCtx, startTime); err != nil {
				return err
			}
		}
	}
	
	return nil
}

// handleJoinStep processes join step logic for parallel task coordination
func (we *WorkflowEngineImpl) handleJoinStep(workflowID string, task interfaces.Task, nextSteps []interfaces.NextStep) bool {
	we.joinMutex.Lock()
	defer we.joinMutex.Unlock()
	
	// Check if any next step is a join step
	for _, nextStep := range nextSteps {
		if nextStep.IsJoinStep {
			// Create join tracker if it doesn't exist
			trackerKey := fmt.Sprintf("%s_%s", workflowID, nextStep.TaskID)
			if _, exists := we.joinTrackers[trackerKey]; !exists {
				// Find all parallel tasks that should complete before this join
				parallelTasks := []string{task.GetID()}
				we.joinTrackers[trackerKey] = newJoinStepTracker(nextStep.TaskID, parallelTasks)
			}
			
			// Mark current task as completed
			allCompleted := we.joinTrackers[trackerKey].markTaskCompleted(task.GetID())
			return allCompleted
		}
	}
	
	return false
}

// executeDynamicPathParallel executes a task and follows its dynamic next steps in parallel
func (we *WorkflowEngineImpl) executeDynamicPathParallel(ctx context.Context, task interfaces.Task, allTasks []interfaces.Task, taskResults map[string]*interfaces.TaskResult, executedTasks map[string]bool, resultsMutex *sync.RWMutex, executedMutex *sync.RWMutex, execCtx interfaces.ExecutionContext, wg *sync.WaitGroup, errorChan chan error, startTime time.Time) error {
	// Check if already executed
	executedMutex.RLock()
	alreadyExecuted := executedTasks[task.GetID()]
	executedMutex.RUnlock()
	
	if alreadyExecuted {
		return nil
	}
	
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	
	// Validate task if validator is provided
	if we.validator != nil {
		if err := we.validator.Validate(task, execCtx); err != nil {
			return fmt.Errorf("task %s validation failed: %w", task.GetID(), err)
		}
	}
	
	// Execute task
	resultChan := we.workerPool.Submit(task, execCtx)
	result := <-resultChan
	
	// Store results safely
	resultsMutex.Lock()
	taskResults[task.GetID()] = result
	resultsMutex.Unlock()
	
	executedMutex.Lock()
	executedTasks[task.GetID()] = true
	executedMutex.Unlock()
	
	// Check if task failed
	if result.IsFailure() {
		return fmt.Errorf("task %s failed: %w", task.GetID(), result.Error)
	}
	
	// Get next tasks dynamically from task result
	nextTaskIDs := result.GetNextTasks()
	for _, nextTaskID := range nextTaskIDs {
		// Find the next task
		var nextTask interfaces.Task
		for _, t := range allTasks {
			if t.GetID() == nextTaskID {
				nextTask = t
				break
			}
		}
		
		if nextTask != nil {
			wg.Add(1)
			go func(nt interfaces.Task) {
				defer wg.Done()
				if err := we.executeDynamicPathParallel(ctx, nt, allTasks, taskResults, executedTasks, resultsMutex, executedMutex, execCtx, wg, errorChan, startTime); err != nil {
					errorChan <- err
				}
			}(nextTask)
		}
	}
	
	return nil
}