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

// AsyncWorkflowExample demonstrates:
// 1. Starting a workflow with database persistence
// 2. Reaching a pending state waiting for async results
// 3. Retriggering the workflow when results arrive
// 4. Automatic cancellation after 30 minutes timeout
func main() {
	fmt.Println("=== Async Workflow with Database Persistence Example ===")
	fmt.Println("This example demonstrates:")
	fmt.Println("- Workflow with database persistence")
	fmt.Println("- Pending state waiting for async results")
	fmt.Println("- Retriggering workflow when results arrive")
	fmt.Println("- Automatic timeout and cancellation after 30 minutes")
	fmt.Println()

	// Create workflow engine with database support
	factory := engine.NewWorkflowEngineFactory()
	workflowEngine, err := factory.CreateDefaultEngine()
	if err != nil {
		log.Fatalf("Failed to create workflow engine: %v", err)
	}

	ctx := context.Background()
	contextFactory := core.NewContextFactory()

	// Scenario 1: Normal workflow execution with pending state
	fmt.Println("--- Scenario 1: Workflow with Pending State ---")
	runAsyncWorkflowExample(ctx, workflowEngine, contextFactory)

	// Scenario 2: Workflow timeout and cancellation
	fmt.Println("\n--- Scenario 2: Workflow Timeout and Cancellation ---")
	runTimeoutCancellationExample(ctx, workflowEngine, contextFactory)

	// Scenario 3: Advanced persistent async workflow with retriggering
	fmt.Println("\n--- Scenario 3: Advanced Persistent Async Workflow ---")
	PersistentAsyncExample()

	fmt.Println("\n🎉 Async workflow examples completed!")
}

// runAsyncWorkflowExample demonstrates the complete async workflow cycle
func runAsyncWorkflowExample(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	// Build async workflow
	workflow := buildAsyncWorkflow()

	// Execute initial workflow (will reach pending state)
	fmt.Println("🚀 Starting async workflow...")
	execCtx := contextFactory.CreateContext(ctx, map[string]interface{}{
		"workflow_id": "async-example-1",
		"start_time":  time.Now(),
	})

	result := engine.Execute(ctx, workflow, execCtx)
	fmt.Printf("Initial execution result: %s\n", result.Status)

	// Simulate waiting for async result
	fmt.Println("⏳ Waiting for async result...")
	time.Sleep(2 * time.Second)

	// Simulate receiving async result and retriggering
	fmt.Println("📨 Async result received! Retriggering workflow...")
	execCtx.SetData("async_result", "external_api_success")
	execCtx.SetData("retrigger_time", time.Now())

	// Retrigger workflow to continue from pending state
	result = engine.Execute(ctx, workflow, execCtx)
	fmt.Printf("Final execution result: %s\n", result.Status)
}

// runTimeoutCancellationExample demonstrates timeout-based cancellation
func runTimeoutCancellationExample(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	// Build workflow with shorter timeout for demo
	workflow := buildTimeoutWorkflow()

	fmt.Println("🚀 Starting workflow with timeout...")
	execCtx := contextFactory.CreateContext(ctx, map[string]interface{}{
		"workflow_id": "timeout-example-1",
		"start_time":  time.Now(),
		"timeout_duration": 5 * time.Second, // Short timeout for demo
	})

	result := engine.Execute(ctx, workflow, execCtx)
	fmt.Printf("Workflow result: %s\n", result.Status)
}

// buildAsyncWorkflow creates a workflow that demonstrates async pattern
func buildAsyncWorkflow() interfaces.Workflow {
	workflowBuilder := builder.NewWorkflowBuilder()

	// Step 1: Initialize workflow
	initTask := core.SimpleTask("init_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("📋 Initializing workflow...")
		execCtx.SetData("initialized", true)
		execCtx.SetData("init_time", time.Now())
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Workflow initialized",
			NextSteps: []interfaces.NextStep{
				{TaskID: "process_task", IsParallel: false},
			},
		}
	})

	// Step 2: Process data and trigger async operation
	processTask := core.SimpleTask("process_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("⚙️ Processing data and triggering async operation...")
		execCtx.SetData("processing_complete", true)
		execCtx.SetData("async_triggered", true)
		execCtx.SetData("async_trigger_time", time.Now())
		
		// Simulate triggering external API call
		fmt.Println("📡 External API call triggered...")
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Async operation triggered",
			NextSteps: []interfaces.NextStep{
				{TaskID: "wait_task", IsParallel: false},
			},
		}
	})

	// Step 3: Wait for async result (pending state)
	waitTask := core.SimpleTask("wait_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("⏸️ Entering pending state - waiting for async result...")
		
		// Check if async result is available
		asyncResult, hasResult := execCtx.GetData("async_result")
		if !hasResult {
			// No result yet - workflow should be in pending state
			fmt.Println("❓ No async result available - workflow pending")
			execCtx.SetData("workflow_state", "pending")
			execCtx.SetData("pending_since", time.Now())
			return &interfaces.TaskResult{
				Status: interfaces.TaskPending,
				Data:   "Waiting for async result",
				// No next steps - workflow will wait
			}
		}

		// Result available - continue workflow
		fmt.Printf("✅ Async result received: %v\n", asyncResult)
		execCtx.SetData("workflow_state", "continuing")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   fmt.Sprintf("Async result: %v", asyncResult),
			NextSteps: []interfaces.NextStep{
				{TaskID: "finalize_task", IsParallel: false},
			},
		}
	})

	// Step 4: Finalize workflow
	finalizeTask := core.SimpleTask("finalize_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("🏁 Finalizing workflow...")
		
		startTime, _ := execCtx.GetData("start_time")
		retriggerTime, _ := execCtx.GetData("retrigger_time")
		
		fmt.Printf("📊 Workflow completed successfully!\n")
		fmt.Printf("   Start time: %v\n", startTime)
		fmt.Printf("   Retrigger time: %v\n", retriggerTime)
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Workflow finalized successfully",
		}
	})

	workflow, err := workflowBuilder.
		NewWorkflow("async-workflow-example").
		SetExecutionMode(interfaces.Sequential).
		AddTask(initTask).
		AddTask(processTask).
		AddTask(waitTask).
		AddTask(finalizeTask).
		Build()

	if err != nil {
		log.Fatalf("Failed to build async workflow: %v", err)
	}

	return workflow
}

// buildTimeoutWorkflow creates a workflow that demonstrates timeout cancellation
func buildTimeoutWorkflow() interfaces.Workflow {
	workflowBuilder := builder.NewWorkflowBuilder()

	// Step 1: Initialize with timeout monitoring
	initTask := core.SimpleTask("timeout_init", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("📋 Initializing workflow with timeout monitoring...")
		execCtx.SetData("timeout_start", time.Now())
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Timeout workflow initialized",
			NextSteps: []interfaces.NextStep{
				{TaskID: "timeout_wait", IsParallel: false},
			},
		}
	})

	// Step 2: Wait with timeout check
	timeoutWaitTask := core.SimpleTask("timeout_wait", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("⏰ Checking for timeout...")
		
		timeoutStart, _ := execCtx.GetData("timeout_start")
		timeoutDuration, _ := execCtx.GetData("timeout_duration")
		
		if startTime, ok := timeoutStart.(time.Time); ok {
			if duration, ok := timeoutDuration.(time.Duration); ok {
				if time.Since(startTime) > duration {
					fmt.Println("⏰ Timeout reached! Triggering cancellation...")
					return &interfaces.TaskResult{
						Status: interfaces.TaskCompleted,
						Data:   "Timeout detected",
						NextSteps: []interfaces.NextStep{
							{TaskID: "cancel_task", IsParallel: false},
						},
					}
				}
			}
		}

		// Check for async result
		asyncResult, hasResult := execCtx.GetData("async_result")
		if !hasResult {
			fmt.Println("⏳ Still waiting for async result...")
			// Simulate waiting a bit longer
			time.Sleep(6 * time.Second) // This will cause timeout
			return &interfaces.TaskResult{
				Status: interfaces.TaskPending,
				Data:   "Still waiting",
			}
		}

		fmt.Printf("✅ Result received: %v\n", asyncResult)
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Result received in time",
		}
	})

	// Step 3: Cancel workflow
	cancelTask := core.SimpleTask("cancel_task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("❌ Cancelling workflow due to timeout...")
		
		// Perform cleanup operations
		fmt.Println("🧹 Cleaning up resources...")
		fmt.Println("📧 Sending timeout notification...")
		fmt.Println("📝 Logging timeout event...")
		
		execCtx.SetData("cancellation_reason", "timeout")
		execCtx.SetData("cancelled_at", time.Now())
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskFailed,
			Data:   "Workflow cancelled due to timeout",
			Error:  fmt.Errorf("workflow timeout after 30 minutes"),
		}
	})

	workflow, err := workflowBuilder.
		NewWorkflow("timeout-workflow-example").
		SetExecutionMode(interfaces.Sequential).
		AddTask(initTask).
		AddTask(timeoutWaitTask).
		AddTask(cancelTask).
		Build()

	if err != nil {
		log.Fatalf("Failed to build timeout workflow: %v", err)
	}

	return workflow
}