package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"
	"workflow/pkg/builder"
	"workflow/pkg/core"
	"workflow/pkg/engine"
	"workflow/pkg/interfaces"
	"github.com/google/uuid"
)

// PersistentAsyncExample demonstrates:
// 1. Workflow persistence in database
// 2. Workflow state management (pending, running, completed)
// 3. Retriggering workflows from database
// 4. Timeout-based workflow cancellation
func PersistentAsyncExample() {
	fmt.Println("=== Persistent Async Workflow Example ===")
	fmt.Println("This example demonstrates:")
	fmt.Println("- Database-persisted workflow states")
	fmt.Println("- Workflow retriggering from database")
	fmt.Println("- Timeout monitoring and cancellation")
	fmt.Println("- Complete async workflow lifecycle")
	fmt.Println()

	// Ensure database is configured
	if !isDatabaseConfigured() {
		fmt.Println("⚠️ Database not configured. Setting up environment variables...")
		setupDatabaseEnvironment()
	}

	// Create persistent workflow engine
	factory := engine.NewWorkflowEngineFactory()
	persistentEngine, err := factory.CreatePersistentEngine()
	if err != nil {
		log.Fatalf("Failed to create persistent workflow engine: %v", err)
	}

	ctx := context.Background()
	contextFactory := core.NewContextFactory()

	// Scenario 1: Start workflow and persist to database
	fmt.Println("--- Scenario 1: Start and Persist Workflow ---")
	workflowID := startAndPersistWorkflow(ctx, persistentEngine, contextFactory)

	// Scenario 2: Simulate external async operation
	fmt.Println("\n--- Scenario 2: Simulate External Async Operation ---")
	simulateAsyncOperation(workflowID.String())

	// Scenario 3: Retrigger workflow from database
	fmt.Println("\n--- Scenario 3: Retrigger Workflow from Database ---")
	retriggerWorkflowFromDatabase(ctx, persistentEngine, contextFactory, workflowID)

	// Scenario 4: Demonstrate timeout cancellation
	fmt.Println("\n--- Scenario 4: Timeout Cancellation ---")
	demonstrateTimeoutCancellation(ctx, persistentEngine, contextFactory)

	fmt.Println("\n🎉 Persistent async workflow example completed!")
}

// startAndPersistWorkflow starts a workflow and persists it to database
func startAndPersistWorkflow(ctx context.Context, engine *engine.PersistentWorkflowEngine, contextFactory interfaces.ContextFactory) uuid.UUID {
	// Build the async workflow
	workflow := buildPersistentAsyncWorkflow()

	// Create execution context with initial data
	execCtx := contextFactory.CreateContext(ctx, map[string]interface{}{
		"order_id":     "ORD-12345",
		"customer_id":  "CUST-67890",
		"start_time":   time.Now(),
		"timeout_minutes": 30,
	})

	fmt.Println("🚀 Starting workflow with database persistence...")
	
	// Execute workflow with persistence
	result, dbWorkflow, err := engine.ExecuteWithPersistence(ctx, workflow, execCtx)
	if err != nil {
		log.Fatalf("Failed to execute workflow with persistence: %v", err)
	}

	fmt.Printf("✅ Workflow started and persisted to database\n")
	fmt.Printf("   Database ID: %s\n", dbWorkflow.ID)
	fmt.Printf("   Status: %s\n", result.Status)
	fmt.Printf("   Workflow Name: %s\n", dbWorkflow.Name)

	return dbWorkflow.ID
}

// simulateAsyncOperation simulates an external async operation
func simulateAsyncOperation(workflowID string) {
	fmt.Printf("📡 Simulating external async operation for workflow %s...\n", workflowID)
	fmt.Println("   - Calling external payment API...")
	fmt.Println("   - Processing payment...")
	fmt.Println("   - Waiting for payment confirmation...")
	
	// Simulate processing time
	time.Sleep(3 * time.Second)
	
	fmt.Println("✅ External operation completed!")
	fmt.Println("   - Payment processed successfully")
	fmt.Println("   - Confirmation received")
	fmt.Println("   - Ready to retrigger workflow")
}

// retriggerWorkflowFromDatabase retrieves and continues a workflow from database
func retriggerWorkflowFromDatabase(ctx context.Context, engine *engine.PersistentWorkflowEngine, contextFactory interfaces.ContextFactory, workflowID uuid.UUID) {
	fmt.Printf("🔄 Retriggering workflow %s from database...\n", workflowID)

	// Restore workflow from database
	_, dbWorkflow, err := engine.GetWorkflowFromDB(ctx, workflowID)
	if err != nil {
		log.Fatalf("Failed to restore workflow: %v", err)
	}

	fmt.Printf("✅ Workflow restored from database\n")
	fmt.Printf("   Status: %s\n", dbWorkflow.Status)
	fmt.Printf("   Name: %s\n", dbWorkflow.Name)

	// Create new execution context with async result
	execCtx := contextFactory.CreateContext(ctx, map[string]interface{}{
		"order_id":        "ORD-12345",
		"customer_id":     "CUST-67890",
		"async_result":    "payment_confirmed",
		"payment_id":     "PAY-98765",
		"retrigger_time": time.Now(),
	})

	// Rebuild workflow for continuation
	workflowDef := buildPersistentAsyncWorkflow()

	// Continue workflow execution
	fmt.Println("▶️ Continuing workflow execution...")
	result, updatedWorkflow, err := engine.ExecuteWithPersistence(ctx, workflowDef, execCtx)
	if err != nil {
		log.Fatalf("Failed to continue workflow: %v", err)
	}

	fmt.Printf("🏁 Workflow completed!\n")
	fmt.Printf("   Final Status: %s\n", result.Status)
	fmt.Printf("   Database Status: %s\n", updatedWorkflow.Status)
	fmt.Printf("   Execution Time: %v\n", result.Duration())
}

// demonstrateTimeoutCancellation shows timeout-based workflow cancellation
func demonstrateTimeoutCancellation(ctx context.Context, engine *engine.PersistentWorkflowEngine, contextFactory interfaces.ContextFactory) {
	fmt.Println("⏰ Demonstrating timeout cancellation...")

	// Build workflow with short timeout for demo
	workflow := buildTimeoutDemoWorkflow()

	// Create execution context with short timeout
	execCtx := contextFactory.CreateContext(ctx, map[string]interface{}{
		"order_id":        "ORD-TIMEOUT",
		"start_time":      time.Now(),
		"timeout_seconds": 5, // Short timeout for demo
	})

	fmt.Println("🚀 Starting workflow with 5-second timeout...")
	
	// Execute workflow
	result, dbWorkflow, err := engine.ExecuteWithPersistence(ctx, workflow, execCtx)
	if err != nil {
		log.Printf("Workflow execution error: %v", err)
	}

	fmt.Printf("⏰ Timeout workflow result:\n")
	fmt.Printf("   Status: %s\n", result.Status)
	fmt.Printf("   Database Status: %s\n", dbWorkflow.Status)
	if result.Error != nil {
		fmt.Printf("   Error: %s\n", result.Error.Error())
	}
}

// buildPersistentAsyncWorkflow creates the main async workflow
func buildPersistentAsyncWorkflow() interfaces.Workflow {
	workflowBuilder := builder.NewWorkflowBuilder()

	// Step 1: Initialize order processing
	initTask := core.SimpleTask("init_order", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		orderID, _ := execCtx.GetData("order_id")
		customerID, _ := execCtx.GetData("customer_id")
		
		fmt.Printf("📋 Initializing order processing...\n")
		fmt.Printf("   Order ID: %v\n", orderID)
		fmt.Printf("   Customer ID: %v\n", customerID)
		
		execCtx.SetData("order_status", "initialized")
		execCtx.SetData("init_time", time.Now())
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Order initialized",
			NextSteps: []interfaces.NextStep{
				{TaskID: "validate_order", IsParallel: false},
			},
		}
	})

	// Step 2: Validate order
	validateTask := core.SimpleTask("validate_order", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("✅ Validating order details...")
		
		// Simulate validation
		time.Sleep(500 * time.Millisecond)
		
		execCtx.SetData("order_status", "validated")
		execCtx.SetData("validation_time", time.Now())
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Order validated",
			NextSteps: []interfaces.NextStep{
				{TaskID: "trigger_payment", IsParallel: false},
			},
		}
	})

	// Step 3: Trigger payment processing
	triggerPaymentTask := core.SimpleTask("trigger_payment", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("💳 Triggering payment processing...")
		fmt.Println("   - Calling payment gateway API")
		fmt.Println("   - Payment request submitted")
		
		execCtx.SetData("payment_triggered", true)
		execCtx.SetData("payment_trigger_time", time.Now())
		execCtx.SetData("order_status", "payment_pending")
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Payment processing triggered",
			NextSteps: []interfaces.NextStep{
				{TaskID: "wait_payment", IsParallel: false},
			},
		}
	})

	// Step 4: Wait for payment confirmation (pending state)
	waitPaymentTask := core.SimpleTask("wait_payment", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("⏸️ Waiting for payment confirmation...")
		
		// Check if payment result is available
		asyncResult, hasResult := execCtx.GetData("async_result")
		if !hasResult {
			fmt.Println("❓ Payment confirmation not yet received")
			fmt.Println("   - Workflow entering pending state")
			fmt.Println("   - Will wait for external payment confirmation")
			
			execCtx.SetData("workflow_state", "pending_payment")
			execCtx.SetData("pending_since", time.Now())
			execCtx.SetData("order_status", "awaiting_payment")
			
			return &interfaces.TaskResult{
				Status: interfaces.TaskPending,
				Data:   "Waiting for payment confirmation",
			}
		}

		// Payment result received
		fmt.Printf("✅ Payment confirmation received: %v\n", asyncResult)
		paymentID, _ := execCtx.GetData("payment_id")
		fmt.Printf("   Payment ID: %v\n", paymentID)
		
		execCtx.SetData("workflow_state", "payment_confirmed")
		execCtx.SetData("order_status", "payment_confirmed")
		execCtx.SetData("payment_confirmed_time", time.Now())
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   fmt.Sprintf("Payment confirmed: %v", asyncResult),
			NextSteps: []interfaces.NextStep{
				{TaskID: "fulfill_order", IsParallel: false},
			},
		}
	})

	// Step 5: Fulfill order
	fulfillTask := core.SimpleTask("fulfill_order", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("📦 Fulfilling order...")
		fmt.Println("   - Updating inventory")
		fmt.Println("   - Preparing shipment")
		fmt.Println("   - Sending confirmation email")
		
		// Simulate fulfillment
		time.Sleep(1 * time.Second)
		
		execCtx.SetData("order_status", "fulfilled")
		execCtx.SetData("fulfillment_time", time.Now())
		
		// Calculate total processing time
		startTime, _ := execCtx.GetData("start_time")
		if start, ok := startTime.(time.Time); ok {
			processingTime := time.Since(start)
			execCtx.SetData("total_processing_time", processingTime)
			fmt.Printf("   Total processing time: %v\n", processingTime)
		}
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Order fulfilled successfully",
		}
	})

	workflow, err := workflowBuilder.
		NewWorkflow("persistent-async-order-processing").
		SetExecutionMode(interfaces.Sequential).
		AddTask(initTask).
		AddTask(validateTask).
		AddTask(triggerPaymentTask).
		AddTask(waitPaymentTask).
		AddTask(fulfillTask).
		Build()

	if err != nil {
		log.Fatalf("Failed to build persistent async workflow: %v", err)
	}

	return workflow
}

// buildTimeoutDemoWorkflow creates a workflow for timeout demonstration
func buildTimeoutDemoWorkflow() interfaces.Workflow {
	workflowBuilder := builder.NewWorkflowBuilder()

	// Timeout monitoring task
	timeoutTask := core.SimpleTask("timeout_monitor", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("⏰ Monitoring workflow timeout...")
		
		startTime, _ := execCtx.GetData("start_time")
		timeoutSeconds, _ := execCtx.GetData("timeout_seconds")
		
		if start, ok := startTime.(time.Time); ok {
			if timeout, ok := timeoutSeconds.(int); ok {
				elapsed := time.Since(start)
				timeoutDuration := time.Duration(timeout) * time.Second
				
				fmt.Printf("   Elapsed: %v, Timeout: %v\n", elapsed, timeoutDuration)
				
				if elapsed > timeoutDuration {
					fmt.Println("❌ Workflow timeout detected!")
					fmt.Println("   - Initiating cancellation procedures")
					fmt.Println("   - Cleaning up resources")
					fmt.Println("   - Sending timeout notifications")
					
					execCtx.SetData("cancellation_reason", "timeout")
					execCtx.SetData("cancelled_at", time.Now())
					
					return &interfaces.TaskResult{
						Status: interfaces.TaskFailed,
						Data:   "Workflow cancelled due to timeout",
						Error:  fmt.Errorf("workflow timeout after %v", timeoutDuration),
					}
				}
			}
		}

		// Simulate waiting longer than timeout
		fmt.Println("⏳ Simulating long-running operation...")
		time.Sleep(6 * time.Second) // This will trigger timeout
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Operation completed",
		}
	})

	workflow, err := workflowBuilder.
		NewWorkflow("timeout-demo-workflow").
		SetExecutionMode(interfaces.Sequential).
		AddTask(timeoutTask).
		Build()

	if err != nil {
		log.Fatalf("Failed to build timeout demo workflow: %v", err)
	}

	return workflow
}

// Helper functions
func isDatabaseConfigured() bool {
	requiredVars := []string{"DB_HOST", "DB_PORT", "DB_USER", "DB_PASSWORD", "DB_NAME"}
	for _, varName := range requiredVars {
		if os.Getenv(varName) == "" {
			return false
		}
	}
	return true
}

func setupDatabaseEnvironment() {
	// Set default database environment variables for demo
	os.Setenv("DB_HOST", "localhost")
	os.Setenv("DB_PORT", "5433")
	os.Setenv("DB_USER", "postgres")
	os.Setenv("DB_PASSWORD", "password")
	os.Setenv("DB_NAME", "workflow_db")
	fmt.Println("✅ Database environment variables configured")
}