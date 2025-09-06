package engine

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/google/uuid"
	"workflow/pkg/db"
	"workflow/pkg/interfaces"
	"workflow/pkg/repository"
)

// PersistentWorkflowEngine extends WorkflowEngine with database persistence
type PersistentWorkflowEngine struct {
	*WorkflowEngineImpl
	repository *repository.WorkflowRepository
}

// NewPersistentWorkflowEngine creates a new persistent workflow engine
func NewPersistentWorkflowEngine(database *sql.DB, workerPool interfaces.WorkerPool, validator interfaces.TaskValidator, contextFactory interfaces.ContextFactory) *PersistentWorkflowEngine {
	baseEngine := NewWorkflowEngine(workerPool, validator, contextFactory)
	return &PersistentWorkflowEngine{
		WorkflowEngineImpl: baseEngine,
		repository:         repository.NewWorkflowRepository(database),
	}
}

// ExecuteWithPersistence executes a workflow and persists its state to database
func (pwe *PersistentWorkflowEngine) ExecuteWithPersistence(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) (*interfaces.WorkflowResult, *db.Workflow, error) {
	// Save workflow to database before execution
	dbWorkflow, err := pwe.repository.SaveWorkflow(ctx, workflow)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to save workflow: %w", err)
	}

	// Update status to running
	startTime := time.Now()
	dbWorkflow, err = pwe.repository.UpdateWorkflowExecution(ctx, dbWorkflow.ID, "running", &startTime, nil, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to update workflow status to running: %w", err)
	}

	// Execute workflow
	result := pwe.WorkflowEngineImpl.Execute(ctx, workflow, execCtx)

	// Update workflow with execution results
	completedTime := time.Now()
	status := "completed"
	var errorMessage *string

	if result.Error != nil {
		status = "failed"
		errorMsg := result.Error.Error()
		errorMessage = &errorMsg
	}

	dbWorkflow, err = pwe.repository.UpdateWorkflowExecution(ctx, dbWorkflow.ID, status, &startTime, &completedTime, errorMessage)
	if err != nil {
		return result, dbWorkflow, fmt.Errorf("failed to update workflow execution results: %w", err)
	}

	return result, dbWorkflow, nil
}

// ExecuteAsyncWithPersistence executes a workflow asynchronously and persists its state
func (pwe *PersistentWorkflowEngine) ExecuteAsyncWithPersistence(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) (<-chan *PersistentWorkflowResult, error) {
	// Save workflow to database before execution
	dbWorkflow, err := pwe.repository.SaveWorkflow(ctx, workflow)
	if err != nil {
		return nil, fmt.Errorf("failed to save workflow: %w", err)
	}

	resultChan := make(chan *PersistentWorkflowResult, 1)

	go func() {
		defer close(resultChan)

		// Update status to running
		startTime := time.Now()
		dbWorkflow, err := pwe.repository.UpdateWorkflowExecution(ctx, dbWorkflow.ID, "running", &startTime, nil, nil)
		if err != nil {
			resultChan <- &PersistentWorkflowResult{
				WorkflowResult: &interfaces.WorkflowResult{
					Status:    interfaces.WorkflowFailed,
					Error:     fmt.Errorf("failed to update workflow status: %w", err),
					StartTime: startTime,
					EndTime:   time.Now(),
				},
				DBWorkflow: dbWorkflow,
			}
			return
		}

		// Execute workflow
		result := pwe.WorkflowEngineImpl.Execute(ctx, workflow, execCtx)

		// Update workflow with execution results
		completedTime := time.Now()
		status := "completed"
		var errorMessage *string

		if result.Error != nil {
			status = "failed"
			errorMsg := result.Error.Error()
			errorMessage = &errorMsg
		}

		dbWorkflow, err = pwe.repository.UpdateWorkflowExecution(ctx, dbWorkflow.ID, status, &startTime, &completedTime, errorMessage)
		if err != nil {
			// Log error but don't fail the workflow result
			fmt.Printf("Warning: failed to update workflow execution results: %v\n", err)
		}

		resultChan <- &PersistentWorkflowResult{
			WorkflowResult: result,
			DBWorkflow:     dbWorkflow,
		}
	}()

	return resultChan, nil
}

// GetWorkflowFromDB retrieves a workflow from the database and restores it
func (pwe *PersistentWorkflowEngine) GetWorkflowFromDB(ctx context.Context, workflowID uuid.UUID) (interfaces.Workflow, *db.Workflow, error) {
	dbWorkflow, err := pwe.repository.GetWorkflow(ctx, workflowID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get workflow from database: %w", err)
	}

	workflow, err := pwe.repository.RestoreWorkflow(ctx, dbWorkflow)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to restore workflow: %w", err)
	}

	return workflow, dbWorkflow, nil
}

// GetWorkflowByNameFromDB retrieves a workflow by name from the database
func (pwe *PersistentWorkflowEngine) GetWorkflowByNameFromDB(ctx context.Context, name string) (interfaces.Workflow, *db.Workflow, error) {
	dbWorkflow, err := pwe.repository.GetWorkflowByName(ctx, name)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get workflow by name from database: %w", err)
	}

	workflow, err := pwe.repository.RestoreWorkflow(ctx, dbWorkflow)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to restore workflow: %w", err)
	}

	return workflow, dbWorkflow, nil
}

// ListWorkflows returns a list of workflows from the database
func (pwe *PersistentWorkflowEngine) ListWorkflows(ctx context.Context, limit, offset int32) ([]db.Workflow, error) {
	return pwe.repository.ListWorkflows(ctx, limit, offset)
}

// ListWorkflowsByStatus returns workflows filtered by status
func (pwe *PersistentWorkflowEngine) ListWorkflowsByStatus(ctx context.Context, status string, limit, offset int32) ([]db.Workflow, error) {
	return pwe.repository.ListWorkflowsByStatus(ctx, status, limit, offset)
}

// DeleteWorkflow removes a workflow from the database
func (pwe *PersistentWorkflowEngine) DeleteWorkflow(ctx context.Context, workflowID uuid.UUID) error {
	return pwe.repository.DeleteWorkflow(ctx, workflowID)
}

// ResumeWorkflow resumes execution of a persisted workflow
func (pwe *PersistentWorkflowEngine) ResumeWorkflow(ctx context.Context, workflowID uuid.UUID, execCtx interfaces.ExecutionContext) (*interfaces.WorkflowResult, error) {
	// Get workflow from database
	workflow, dbWorkflow, err := pwe.GetWorkflowFromDB(ctx, workflowID)
	if err != nil {
		return nil, fmt.Errorf("failed to get workflow for resume: %w", err)
	}

	// Check if workflow can be resumed
	if dbWorkflow.Status == "completed" || dbWorkflow.Status == "failed" {
		return nil, fmt.Errorf("cannot resume workflow with status: %s", dbWorkflow.Status)
	}

	// Execute workflow
	result, _, err := pwe.ExecuteWithPersistence(ctx, workflow, execCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to resume workflow execution: %w", err)
	}

	return result, nil
}

// PersistentWorkflowResult combines workflow execution result with database record
type PersistentWorkflowResult struct {
	*interfaces.WorkflowResult
	DBWorkflow *db.Workflow
}

// GetDatabaseID returns the database ID of the workflow
func (pwr *PersistentWorkflowResult) GetDatabaseID() uuid.UUID {
	if pwr.DBWorkflow != nil {
		return pwr.DBWorkflow.ID
	}
	return uuid.Nil
}

// GetDatabaseStatus returns the database status of the workflow
func (pwr *PersistentWorkflowResult) GetDatabaseStatus() string {
	if pwr.DBWorkflow != nil {
		return pwr.DBWorkflow.Status
	}
	return "unknown"
}