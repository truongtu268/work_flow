package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"workflow/pkg/core"
	"workflow/pkg/db"
	"workflow/pkg/interfaces"
)

// WorkflowRepository provides database operations for workflows
type WorkflowRepository struct {
	db      *sql.DB
	queries *db.Queries
}

// NewWorkflowRepository creates a new workflow repository
func NewWorkflowRepository(database *sql.DB) *WorkflowRepository {
	return &WorkflowRepository{
		db:      database,
		queries: db.New(database),
	}
}

// WorkflowData represents the JSON structure stored in the database
type WorkflowData struct {
	ID            string                 `json:"id"`
	Tasks         []TaskData             `json:"tasks"`
	ExecutionMode string                 `json:"execution_mode"`
	Timeout       int64                  `json:"timeout_seconds"`
	Metadata      map[string]string      `json:"metadata,omitempty"`
}

// TaskData represents task information stored in JSON
type TaskData struct {
	ID           string                 `json:"id"`
	Name         string                 `json:"name"`
	Type         string                 `json:"type"`
	Dependencies []string               `json:"dependencies"`
	Timeout      int64                  `json:"timeout_seconds"`
	RetryCount   int                    `json:"retry_count"`
	FailurePolicy string                `json:"failure_policy"`
	Metadata     map[string]string      `json:"metadata,omitempty"`
}

// cleanString removes null bytes and other problematic characters from strings
func cleanString(s string) string {
	result := make([]rune, 0, len(s))
	for _, r := range s {
		if r != 0 && r != '\x00' { // Remove null bytes
			result = append(result, r)
		}
	}
	return string(result)
}

// SaveWorkflow saves a workflow to the database
func (r *WorkflowRepository) SaveWorkflow(ctx context.Context, workflow interfaces.Workflow) (*db.Workflow, error) {
	// Convert workflow to JSON data
	workflowData, err := r.workflowToData(workflow)
	if err != nil {
		return nil, fmt.Errorf("failed to convert workflow to data: %w", err)
	}

	// Clean all string fields to remove null bytes
	workflowData.ID = cleanString(workflowData.ID)
	workflowData.ExecutionMode = cleanString(workflowData.ExecutionMode)
	
	for i := range workflowData.Tasks {
		workflowData.Tasks[i].ID = cleanString(workflowData.Tasks[i].ID)
		workflowData.Tasks[i].Name = cleanString(workflowData.Tasks[i].Name)
		workflowData.Tasks[i].Type = cleanString(workflowData.Tasks[i].Type)
		workflowData.Tasks[i].FailurePolicy = cleanString(workflowData.Tasks[i].FailurePolicy)
		
		for j := range workflowData.Tasks[i].Dependencies {
			workflowData.Tasks[i].Dependencies[j] = cleanString(workflowData.Tasks[i].Dependencies[j])
		}
	}

	// Use standard JSON marshaling after cleaning
	jsonData, err := json.Marshal(workflowData)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal workflow data: %w", err)
	}

	// Create workflow in database
	params := db.CreateWorkflowParams{
		Name:           cleanString(workflow.GetID()), // Clean the name as well
		Status:         "pending",
		WorkflowData:   jsonData,
		ExecutionMode:  cleanString(string(workflow.GetExecutionMode())),
		TimeoutSeconds: int32(workflow.GetTimeout().Seconds()),
	}

	dbWorkflow, err := r.queries.CreateWorkflow(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("failed to create workflow: %w", err)
	}

	return &dbWorkflow, nil
}

// GetWorkflow retrieves a workflow from the database by ID
func (r *WorkflowRepository) GetWorkflow(ctx context.Context, id uuid.UUID) (*db.Workflow, error) {
	workflow, err := r.queries.GetWorkflow(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("failed to get workflow: %w", err)
	}
	return &workflow, nil
}

// GetWorkflowByName retrieves a workflow from the database by name
func (r *WorkflowRepository) GetWorkflowByName(ctx context.Context, name string) (*db.Workflow, error) {
	workflow, err := r.queries.GetWorkflowByName(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("failed to get workflow by name: %w", err)
	}
	return &workflow, nil
}

// UpdateWorkflowStatus updates the status of a workflow
func (r *WorkflowRepository) UpdateWorkflowStatus(ctx context.Context, id uuid.UUID, status string) (*db.Workflow, error) {
	params := db.UpdateWorkflowStatusParams{
		ID:     id,
		Status: status,
	}

	workflow, err := r.queries.UpdateWorkflowStatus(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("failed to update workflow status: %w", err)
	}
	return &workflow, nil
}

// UpdateWorkflowExecution updates workflow execution details
func (r *WorkflowRepository) UpdateWorkflowExecution(ctx context.Context, id uuid.UUID, status string, startedAt, completedAt *time.Time, errorMessage *string) (*db.Workflow, error) {
	params := db.UpdateWorkflowExecutionParams{
		ID:     id,
		Status: status,
	}

	if startedAt != nil {
		params.StartedAt = sql.NullTime{Time: *startedAt, Valid: true}
	}

	if completedAt != nil {
		params.CompletedAt = sql.NullTime{Time: *completedAt, Valid: true}
	}

	if errorMessage != nil {
		params.ErrorMessage = sql.NullString{String: *errorMessage, Valid: true}
	}

	workflow, err := r.queries.UpdateWorkflowExecution(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("failed to update workflow execution: %w", err)
	}
	return &workflow, nil
}

// ListWorkflows retrieves workflows with pagination
func (r *WorkflowRepository) ListWorkflows(ctx context.Context, limit, offset int32) ([]db.Workflow, error) {
	params := db.ListWorkflowsParams{
		Limit:  limit,
		Offset: offset,
	}

	workflows, err := r.queries.ListWorkflows(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("failed to list workflows: %w", err)
	}
	return workflows, nil
}

// ListWorkflowsByStatus retrieves workflows by status with pagination
func (r *WorkflowRepository) ListWorkflowsByStatus(ctx context.Context, status string, limit, offset int32) ([]db.Workflow, error) {
	params := db.ListWorkflowsByStatusParams{
		Status: status,
		Limit:  limit,
		Offset: offset,
	}

	workflows, err := r.queries.ListWorkflowsByStatus(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("failed to list workflows by status: %w", err)
	}
	return workflows, nil
}

// DeleteWorkflow deletes a workflow from the database
func (r *WorkflowRepository) DeleteWorkflow(ctx context.Context, id uuid.UUID) error {
	err := r.queries.DeleteWorkflow(ctx, id)
	if err != nil {
		return fmt.Errorf("failed to delete workflow: %w", err)
	}
	return nil
}

// RestoreWorkflow converts database workflow back to domain workflow
func (r *WorkflowRepository) RestoreWorkflow(ctx context.Context, dbWorkflow *db.Workflow) (interfaces.Workflow, error) {
	var workflowData WorkflowData
	if err := json.Unmarshal(dbWorkflow.WorkflowData, &workflowData); err != nil {
		return nil, fmt.Errorf("failed to unmarshal workflow data: %w", err)
	}

	// Create new workflow
	workflow := core.NewWorkflow(workflowData.ID)
	
	// Convert execution mode string to ExecutionMode
	var execMode interfaces.ExecutionMode
	switch workflowData.ExecutionMode {
	case "sequential":
		execMode = interfaces.Sequential
	case "parallel":
		execMode = interfaces.Parallel
	case "mixed":
		execMode = interfaces.Mixed
	default:
		execMode = interfaces.Mixed // Default to mixed
	}
	workflow.SetExecutionMode(execMode)
	workflow.SetTimeout(time.Duration(workflowData.Timeout) * time.Second)

	// Restore tasks with simple executor
	for _, taskData := range workflowData.Tasks {
		// Create a simple executor that returns completed status
		executor := func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
			return &interfaces.TaskResult{
				Status:    interfaces.TaskCompleted,
				StartTime: time.Now(),
				EndTime:   time.Now(),
			}
		}
		
		task := core.NewBaseTask(taskData.ID, executor)
		task.SetTimeout(time.Duration(taskData.Timeout) * time.Second)
		
		// Set retry policy
		retryPolicy := interfaces.RetryPolicy{
			MaxRetries: taskData.RetryCount,
			Delay:      1 * time.Second,
			Backoff:    interfaces.ExponentialBackoff,
		}
		task.SetRetryPolicy(retryPolicy)
		
		// Add dependencies
		for _, depID := range taskData.Dependencies {
			task.AddDependency(depID)
		}

		workflow.AddTask(task)
	}

	return workflow, nil
}

// workflowToData converts a domain workflow to WorkflowData
func (r *WorkflowRepository) workflowToData(workflow interfaces.Workflow) (*WorkflowData, error) {
	tasks := workflow.GetTasks()
	taskData := make([]TaskData, len(tasks))

	for i, task := range tasks {
		retryPolicy := task.GetRetryPolicy()
		taskData[i] = TaskData{
			ID:           task.GetID(),
			Name:         task.GetID(), // Use ID as name since Task interface doesn't have GetName
			Type:         "base", // Default type
			Dependencies: task.GetDependencies(),
			Timeout:      int64(task.GetTimeout().Seconds()),
			RetryCount:   retryPolicy.MaxRetries,
			FailurePolicy: "fail", // Default policy
		}
	}

	// Convert execution mode to string
	var execModeStr string
	switch workflow.GetExecutionMode() {
	case interfaces.Sequential:
		execModeStr = "sequential"
	case interfaces.Parallel:
		execModeStr = "parallel"
	case interfaces.Mixed:
		execModeStr = "mixed"
	default:
		execModeStr = "mixed"
	}

	return &WorkflowData{
		ID:            workflow.GetID(),
		Tasks:         taskData,
		ExecutionMode: execModeStr,
		Timeout:       int64(workflow.GetTimeout().Seconds()),
	}, nil
}