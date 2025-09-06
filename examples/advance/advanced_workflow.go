package main

import (
	"context"
	"fmt"
	"log"
	"time"
	"workflow/pkg/builder"
	"workflow/pkg/core"
	"workflow/pkg/engine"
	"workflow/pkg/interfaces"
)

func main() {
	fmt.Println("=== Advanced Workflow Example ===")
	fmt.Println("Demonstrating: Failure Handling, Retry Logic, Parallel Execution, and Join Steps")
	fmt.Println()
	
	// Example 1: Successful workflow with parallel execution and join
	fmt.Println("--- Example 1: Successful Workflow ---")
	runSuccessfulWorkflow()
	fmt.Println()
	
	// Example 2: Workflow with failure handling
	fmt.Println("--- Example 2: Workflow with Failure Handling ---")
	runFailureWorkflow()
	fmt.Println()
}

func runSuccessfulWorkflow() {
	// Create workflow engine using factory (will use database if env vars are set)
	factory := &engine.WorkflowEngineFactory{}
	workflowEngine, err := factory.CreateDefaultEngine()
	if err != nil {
		log.Fatalf("Failed to create workflow engine: %v", err)
	}
	
	ctx := context.Background()
	contextFactory := core.NewContextFactory()
	
	// Create tasks with failure handling and parallel execution
	dataTask := core.TaskWithFailurePolicy("data_processor", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Processing data...")
		time.Sleep(100 * time.Millisecond)
		
		// Store processed data in context
		execCtx.SetData("processed_data", "processed_good_data")
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "processed_good_data",
			NextSteps: []interfaces.NextStep{
				{TaskID: "parallel_task_1", IsParallel: true, IsJoinStep: false},
				{TaskID: "parallel_task_2", IsParallel: true, IsJoinStep: false},
			},
		}
	}, &interfaces.FailurePolicy{
		MaxRetries: 2,
		Action:     interfaces.FailureActionRetry,
	})
	
	parallelTask1 := core.SimpleTask("parallel_task_1", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Parallel Task 1 executing...")
		time.Sleep(150 * time.Millisecond)
		
		// Get data from context
		processedData, _ := execCtx.GetData("processed_data")
		fmt.Printf("Task 1 working with: %v\n", processedData)
		
		// Store result
		execCtx.SetData("task1_result", "task1_completed")
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "task1_completed",
			NextSteps: []interfaces.NextStep{
				{TaskID: "join_task", IsParallel: false, IsJoinStep: true},
			},
		}
	})
	
	parallelTask2 := core.SimpleTask("parallel_task_2", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Parallel Task 2 executing...")
		time.Sleep(120 * time.Millisecond)
		
		// Get data from context
		processedData, _ := execCtx.GetData("processed_data")
		fmt.Printf("Task 2 working with: %v\n", processedData)
		
		// Store result
		execCtx.SetData("task2_result", "task2_completed")
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "task2_completed",
			NextSteps: []interfaces.NextStep{
				{TaskID: "join_task", IsParallel: false, IsJoinStep: true},
			},
		}
	})
	
	joinTask := core.JoinTask("join_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Join task: All parallel tasks completed!")
		
		// Collect results from parallel tasks
		result1, _ := execCtx.GetData("task1_result")
		result2, _ := execCtx.GetData("task2_result")
		
		finalResult := fmt.Sprintf("Combined: %v + %v", result1, result2)
		fmt.Printf("Final result: %s\n", finalResult)
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   finalResult,
			NextSteps: []interfaces.NextStep{
				{TaskID: "final_task", IsParallel: false, IsJoinStep: false},
			},
		}
	})
	
	finalTask := core.SimpleTask("final_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Final task: Workflow completed successfully!")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "workflow_complete",
		}
	})
	
	// Build workflow
	workflow, err := builder.NewWorkflowBuilder().
		NewWorkflow("advanced_workflow_success").
		AddTask(dataTask).
		AddTask(parallelTask1).
		AddTask(parallelTask2).
		AddTask(joinTask).
		AddTask(finalTask).
		Build()
	
	if err != nil {
		log.Printf("Error building workflow: %v", err)
		return
	}
	
	// Execute workflow
	execCtx := contextFactory.CreateContext(ctx, nil)
	result := workflowEngine.Execute(ctx, workflow, execCtx)
	
	if result.Status == interfaces.WorkflowCompleted {
		fmt.Println("✓ Workflow completed successfully")
	} else {
		fmt.Printf("✗ Workflow failed: %v\n", result.Error)
	}
}

func runFailureWorkflow() {
	// Create workflow engine using factory (will use database if env vars are set)
	factory := &engine.WorkflowEngineFactory{}
	workflowEngine, err := factory.CreateDefaultEngine()
	if err != nil {
		log.Fatalf("Failed to create workflow engine: %v", err)
	}
	
	ctx := context.Background()
	contextFactory := core.NewContextFactory()
	
	// Create task that will fail and demonstrate retry logic
	dataTask := core.TaskWithFailurePolicy("data_processor", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Processing bad data (will fail)...")
		time.Sleep(50 * time.Millisecond)
		
		// Simulate failure
		return &interfaces.TaskResult{
			Status: interfaces.TaskFailed,
			Error:  fmt.Errorf("invalid data format"),
			NextSteps: []interfaces.NextStep{
				{TaskID: "error_handler", IsParallel: false, IsJoinStep: false},
			},
		}
	}, &interfaces.FailurePolicy{
		MaxRetries: 2,
		Action:     interfaces.FailureActionRetry,
		OnFailure: []interfaces.NextStep{
			{TaskID: "error_handler", IsParallel: false, IsJoinStep: false},
		},
	})
	
	errorHandler := core.SimpleTask("error_handler", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Error handler: Cleaning up after failure...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "error_handled",
			NextSteps: []interfaces.NextStep{
				{TaskID: "final_task", IsParallel: false, IsJoinStep: false},
			},
		}
	})
	
	finalTask := core.SimpleTask("final_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Final task: Workflow completed with error handling!")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "workflow_complete",
		}
	})
	
	// Build workflow
	workflow, err := builder.NewWorkflowBuilder().
		NewWorkflow("advanced_workflow_failure").
		AddTask(dataTask).
		AddTask(errorHandler).
		AddTask(finalTask).
		Build()
	
	if err != nil {
		log.Printf("Error building workflow: %v", err)
		return
	}
	
	// Execute workflow
	execCtx := contextFactory.CreateContext(ctx, nil)
	result := workflowEngine.Execute(ctx, workflow, execCtx)
	
	if result.Status == interfaces.WorkflowCompleted {
		fmt.Println("✓ Workflow completed with error handling")
	} else {
		fmt.Printf("✗ Workflow failed: %v\n", result.Error)
		if result.Error != nil {
			log.Printf("Error details: %v", result.Error)
		}
	}
}