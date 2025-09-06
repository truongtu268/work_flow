package core

import (
	"errors"
	"fmt"
	"time"
	"workflow/pkg/interfaces"
)

// WorkflowImpl implements the Workflow interface
type WorkflowImpl struct {
	id            string
	tasks         []interfaces.Task
	taskMap       map[string]interfaces.Task
	executionMode interfaces.ExecutionMode
	timeout       time.Duration
}

// NewWorkflow creates a new workflow instance
func NewWorkflow(id string) *WorkflowImpl {
	return &WorkflowImpl{
		id:            id,
		tasks:         make([]interfaces.Task, 0),
		taskMap:       make(map[string]interfaces.Task),
		executionMode: interfaces.Mixed, // Default to mixed mode
		timeout:       10 * time.Minute, // Default workflow timeout
	}
}

// GetID returns unique identifier for this workflow
func (w *WorkflowImpl) GetID() string {
	return w.id
}

// GetTasks returns all tasks in the workflow
func (w *WorkflowImpl) GetTasks() []interfaces.Task {
	return w.tasks
}

// AddTask adds a task to the workflow
func (w *WorkflowImpl) AddTask(task interfaces.Task) error {
	if task == nil {
		return errors.New("task cannot be nil")
	}
	
	taskID := task.GetID()
	if taskID == "" {
		return errors.New("task ID cannot be empty")
	}
	
	// Check if task already exists
	if _, exists := w.taskMap[taskID]; exists {
		return fmt.Errorf("task with ID %s already exists", taskID)
	}
	
	w.tasks = append(w.tasks, task)
	w.taskMap[taskID] = task
	return nil
}

// RemoveTask removes a task from the workflow
func (w *WorkflowImpl) RemoveTask(taskID string) error {
	if taskID == "" {
		return errors.New("task ID cannot be empty")
	}
	
	// Check if task exists
	if _, exists := w.taskMap[taskID]; !exists {
		return fmt.Errorf("task with ID %s not found", taskID)
	}
	
	// Remove from task map
	delete(w.taskMap, taskID)
	
	// Remove from tasks slice
	for i, task := range w.tasks {
		if task.GetID() == taskID {
			w.tasks = append(w.tasks[:i], w.tasks[i+1:]...)
			break
		}
	}
	
	return nil
}

// GetExecutionMode returns the execution mode for this workflow
func (w *WorkflowImpl) GetExecutionMode() interfaces.ExecutionMode {
	return w.executionMode
}

// SetExecutionMode sets the execution mode
func (w *WorkflowImpl) SetExecutionMode(mode interfaces.ExecutionMode) {
	w.executionMode = mode
}

// GetTimeout returns the maximum execution time for the entire workflow
func (w *WorkflowImpl) GetTimeout() time.Duration {
	return w.timeout
}

// SetTimeout sets the maximum execution time for the entire workflow
func (w *WorkflowImpl) SetTimeout(timeout time.Duration) {
	w.timeout = timeout
}

// Validate validates the workflow structure and dependencies
func (w *WorkflowImpl) Validate() error {
	if len(w.tasks) == 0 {
		return errors.New("workflow must contain at least one task")
	}
	
	// Validate task dependencies
	for _, task := range w.tasks {
		dependencies := task.GetDependencies()
		for _, depID := range dependencies {
			if _, exists := w.taskMap[depID]; !exists {
				return fmt.Errorf("task %s depends on non-existent task %s", task.GetID(), depID)
			}
		}
	}
	
	// Check for circular dependencies
	if err := w.checkCircularDependencies(); err != nil {
		return err
	}
	
	return nil
}

// checkCircularDependencies uses DFS to detect circular dependencies
func (w *WorkflowImpl) checkCircularDependencies() error {
	visited := make(map[string]bool)
	recStack := make(map[string]bool)
	
	for _, task := range w.tasks {
		taskID := task.GetID()
		if !visited[taskID] {
			if w.hasCycleDFS(taskID, visited, recStack) {
				return fmt.Errorf("circular dependency detected involving task %s", taskID)
			}
		}
	}
	
	return nil
}

// hasCycleDFS performs depth-first search to detect cycles
func (w *WorkflowImpl) hasCycleDFS(taskID string, visited, recStack map[string]bool) bool {
	visited[taskID] = true
	recStack[taskID] = true
	
	task, exists := w.taskMap[taskID]
	if !exists {
		return false
	}
	
	for _, depID := range task.GetDependencies() {
		if !visited[depID] {
			if w.hasCycleDFS(depID, visited, recStack) {
				return true
			}
		} else if recStack[depID] {
			return true
		}
	}
	
	recStack[taskID] = false
	return false
}

// GetTask returns a task by ID
func (w *WorkflowImpl) GetTask(taskID string) (interfaces.Task, bool) {
	task, exists := w.taskMap[taskID]
	return task, exists
}

// GetTaskCount returns the number of tasks in the workflow
func (w *WorkflowImpl) GetTaskCount() int {
	return len(w.tasks)
}

// Clone creates a deep copy of the workflow
func (w *WorkflowImpl) Clone() *WorkflowImpl {
	clone := NewWorkflow(w.id + "_clone")
	clone.executionMode = w.executionMode
	
	// Add all tasks (note: this creates a shallow copy of tasks)
	for _, task := range w.tasks {
		clone.AddTask(task)
	}
	
	return clone
}