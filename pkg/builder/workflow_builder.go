package builder

import (
	"errors"
	"workflow/pkg/core"
	"workflow/pkg/interfaces"
)

// WorkflowBuilderImpl implements the WorkflowBuilder interface
// Follows Builder Pattern for fluent API
type WorkflowBuilderImpl struct {
	workflow        *core.WorkflowImpl
	taskDefinitions map[string]*interfaces.TaskDefinition
	errors          []error
}

// NewWorkflowBuilder creates a new workflow builder
func NewWorkflowBuilder() interfaces.WorkflowBuilder {
	return &WorkflowBuilderImpl{
		workflow:        nil,
		taskDefinitions: make(map[string]*interfaces.TaskDefinition),
		errors:          make([]error, 0),
	}
}

// NewWorkflow creates a new workflow
func (wb *WorkflowBuilderImpl) NewWorkflow(id string) interfaces.WorkflowBuilder {
	if id == "" {
		wb.errors = append(wb.errors, errors.New("workflow ID cannot be empty"))
		return wb
	}
	
	wb.workflow = core.NewWorkflow(id)
	return wb
}

// AddTask adds a task with optional configuration
func (wb *WorkflowBuilderImpl) AddTask(task interfaces.Task, options ...interfaces.TaskOption) interfaces.WorkflowBuilder {
	if wb.workflow == nil {
		wb.errors = append(wb.errors, errors.New("workflow not initialized - call NewWorkflow first"))
		return wb
	}

	// Create task definition
	taskDef := &interfaces.TaskDefinition{
		Task:         task,
		Dependencies: []string{},
		NextSteps:    []interfaces.NextStep{},
	}

	// Apply options
	for _, option := range options {
		option(taskDef)
	}

	// Set dependencies on the task
	if len(taskDef.Dependencies) > 0 {
		if baseTask, ok := task.(*core.BaseTask); ok {
			baseTask.SetDependencies(taskDef.Dependencies)
		}
	}

	// Set next steps on the task
	if len(taskDef.NextSteps) > 0 {
		task.SetDefaultNextSteps(taskDef.NextSteps)
	}

	// Store task definition for later processing
	wb.taskDefinitions[task.GetID()] = taskDef

	// Add task to workflow
	err := wb.workflow.AddTask(task)
	if err != nil {
		wb.errors = append(wb.errors, err)
	}
	return wb
}



// SetExecutionMode sets the execution mode
func (wb *WorkflowBuilderImpl) SetExecutionMode(mode interfaces.ExecutionMode) interfaces.WorkflowBuilder {
	if wb.workflow == nil {
		wb.errors = append(wb.errors, errors.New("workflow not initialized - call NewWorkflow first"))
		return wb
	}
	
	wb.workflow.SetExecutionMode(mode)
	return wb
}

// Build creates the final workflow
func (wb *WorkflowBuilderImpl) Build() (interfaces.Workflow, error) {
	if len(wb.errors) > 0 {
		return nil, wb.errors[0] // Return first error
	}
	
	if wb.workflow == nil {
		return nil, errors.New("workflow not initialized - call NewWorkflow first")
	}
	
	// Validate the workflow before returning
	if err := wb.workflow.Validate(); err != nil {
		return nil, err
	}
	
	return wb.workflow, nil
}



// Reset clears the builder state
func (wb *WorkflowBuilderImpl) Reset() interfaces.WorkflowBuilder {
	wb.workflow = nil
	wb.taskDefinitions = make(map[string]*interfaces.TaskDefinition)
	wb.errors = make([]error, 0)
	return wb
}

// GetErrors returns any validation errors
func (wb *WorkflowBuilderImpl) GetErrors() []error {
	return wb.errors
}