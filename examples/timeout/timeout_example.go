package main

import (
	"context"
	"fmt"
	"time"
	"workflow/pkg/core"
	"workflow/pkg/engine"
	"workflow/pkg/interfaces"
)

func main() {
	fmt.Println("=== Timeout Configuration Examples ===")
	
	// Create workflow engine using factory (will use database if env vars are set)
	factory := &engine.WorkflowEngineFactory{}
	workflowEngine, err := factory.CreateDefaultEngine()
	if err != nil {
		fmt.Printf("Failed to create workflow engine: %v\n", err)
		return
	}
	
	ctx := context.Background()
	contextFactory := core.NewContextFactory()
	
	// Example 1: Task-level timeout demonstration
	fmt.Println("\n--- Example 1: Task-level Timeouts ---")
	testTaskTimeouts(ctx, workflowEngine, contextFactory)
	
	// Example 2: Workflow-level timeout demonstration
	fmt.Println("\n--- Example 2: Workflow-level Timeouts ---")
	testWorkflowTimeouts(ctx, workflowEngine, contextFactory)
	
	// Example 3: Mixed timeout scenarios
	fmt.Println("\n--- Example 3: Mixed Timeout Scenarios ---")
	testMixedTimeouts(ctx, workflowEngine, contextFactory)
}

func testTaskTimeouts(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	// Create tasks with different timeouts
	quickTask := core.QuickTask("quick-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Quick task executing (should complete)")
		time.Sleep(500 * time.Millisecond) // Short execution time
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Quick task completed successfully",
		}
	})
	
	timeoutTask := core.TaskWithTimeout("timeout-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Timeout task executing (should timeout)")
		select {
		case <-time.After(3 * time.Second): // Long execution time
			return &interfaces.TaskResult{
				Status: interfaces.TaskCompleted,
				Data:   "This should not complete",
			}
		case <-ctx.Done():
			return &interfaces.TaskResult{
				Status: interfaces.TaskCancelled,
				Error:  ctx.Err(),
			}
		}
	}, 1*time.Second) // 1 second timeout
	
	longRunningTask := core.LongRunningTask("long-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Long running task executing (should complete)")
		time.Sleep(2 * time.Second) // Moderate execution time
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Long running task completed",
		}
	})
	
	// Create workflow and add tasks
	workflow := core.NewWorkflow("task-timeout-demo")
	workflow.AddTask(quickTask)
	workflow.AddTask(timeoutTask)
	workflow.AddTask(longRunningTask)
	workflow.SetExecutionMode(interfaces.Parallel)
	
	// Execute workflow
	execCtx := contextFactory.CreateContext(context.Background(), nil)
	result := engine.Execute(context.Background(), workflow, execCtx)
	
	// Print results
	fmt.Printf("Workflow Status: %v\n", result.Status)
	for taskID, taskResult := range result.TaskResults {
		fmt.Printf("Task %s: Status=%v, Error=%v\n", taskID, taskResult.Status, taskResult.Error)
	}
}

func testWorkflowTimeouts(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	// Create a workflow with short timeout
	quickWorkflow := core.QuickWorkflow("quick-workflow")
	
	// Add tasks that collectively take longer than workflow timeout
	task1 := core.SimpleTask("task1", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Task 1 executing")
		time.Sleep(30 * time.Second) // This will exceed workflow timeout
		return &interfaces.TaskResult{Status: interfaces.TaskCompleted}
	})
	
	task2 := core.SimpleTask("task2", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Task 2 executing")
		time.Sleep(30 * time.Second) // This will exceed workflow timeout
		return &interfaces.TaskResult{Status: interfaces.TaskCompleted}
	})
	
	quickWorkflow.AddTask(task1)
	quickWorkflow.AddTask(task2)
	quickWorkflow.SetExecutionMode(interfaces.Sequential)
	
	fmt.Printf("Workflow timeout: %v\n", quickWorkflow.GetTimeout())
	
	// Execute workflow
	execCtx := contextFactory.CreateContext(context.Background(), nil)
	result := engine.Execute(context.Background(), quickWorkflow, execCtx)
	
	// Print results
	fmt.Printf("Workflow Status: %v\n", result.Status)
	if result.Error != nil {
		fmt.Printf("Workflow Error: %v\n", result.Error)
	}
	fmt.Printf("Execution Time: %v\n", result.EndTime.Sub(result.StartTime))
}

func testMixedTimeouts(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	// Create a batch workflow (30 minute timeout)
	batchWorkflow := core.BatchWorkflow("batch-processing")
	
	// Task with custom timeout and failure policy
	criticalTask := core.TaskWithTimeoutAndFailurePolicy(
		"critical-task",
		func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
			fmt.Println("Critical task executing")
			time.Sleep(2 * time.Second) // Should complete within timeout
			return &interfaces.TaskResult{
				Status: interfaces.TaskCompleted,
				Data:   "Critical processing completed",
			}
		},
		5*time.Second, // 5 second timeout
		&interfaces.FailurePolicy{
			MaxRetries: 2,
			Action:     interfaces.FailureActionFail,
		},
	)
	
	// Task that respects context cancellation
	responsiveTask := core.SimpleTask("responsive-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Responsive task starting")
		
		// Simulate work with context checking
		for i := 0; i < 10; i++ {
			select {
			case <-ctx.Done():
				fmt.Println("Responsive task cancelled gracefully")
				return &interfaces.TaskResult{
					Status: interfaces.TaskCancelled,
					Error:  ctx.Err(),
				}
			case <-time.After(200 * time.Millisecond):
				fmt.Printf("Responsive task progress: %d/10\n", i+1)
			}
		}
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Responsive task completed",
		}
	})
	
	// Set custom timeout for responsive task (cast to BaseTask to access SetTimeout)
	if baseTask, ok := responsiveTask.(*core.BaseTask); ok {
		baseTask.SetTimeout(1 * time.Second)
	}
	
	batchWorkflow.AddTask(criticalTask)
	batchWorkflow.AddTask(responsiveTask)
	batchWorkflow.SetExecutionMode(interfaces.Parallel)
	
	fmt.Printf("Batch workflow timeout: %v\n", batchWorkflow.GetTimeout())
	fmt.Printf("Critical task timeout: %v\n", criticalTask.GetTimeout())
	fmt.Printf("Responsive task timeout: %v\n", responsiveTask.GetTimeout())
	
	// Execute workflow
	execCtx := contextFactory.CreateContext(context.Background(), nil)
	result := engine.Execute(context.Background(), batchWorkflow, execCtx)
	
	// Print detailed results
	fmt.Printf("\nBatch Workflow Results:\n")
	fmt.Printf("Status: %v\n", result.Status)
	fmt.Printf("Execution Time: %v\n", result.EndTime.Sub(result.StartTime))
	
	for taskID, taskResult := range result.TaskResults {
		fmt.Printf("\nTask: %s\n", taskID)
		fmt.Printf("  Status: %v\n", taskResult.Status)
		fmt.Printf("  Duration: %v\n", taskResult.EndTime.Sub(taskResult.StartTime))
		if taskResult.Error != nil {
			fmt.Printf("  Error: %v\n", taskResult.Error)
		}
		if taskResult.Data != nil {
			fmt.Printf("  Data: %v\n", taskResult.Data)
		}
	}
	
	// Demonstrate timeout configuration best practices
	fmt.Println("\n--- Timeout Configuration Best Practices ---")
	fmt.Println("1. Set task timeouts based on expected execution time + buffer")
	fmt.Println("2. Use workflow timeouts to prevent runaway workflows")
	fmt.Println("3. Implement graceful cancellation in long-running tasks")
	fmt.Println("4. Use different timeout strategies for different task types:")
	fmt.Println("   - QuickTask: For fast operations (< 1 minute)")
	fmt.Println("   - LongRunningTask: For extended operations (> 5 minutes)")
	fmt.Println("   - TaskWithTimeout: For custom timeout requirements")
	fmt.Println("5. Consider retry policies with timeout failures")
	fmt.Println("6. Monitor timeout patterns to optimize configurations")
}