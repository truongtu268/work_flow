package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"workflow/pkg/builder"
	"workflow/pkg/core"
	"workflow/pkg/database"
	"workflow/pkg/engine"
	"workflow/pkg/interfaces"
)

// SimpleTaskValidator implements TaskValidator interface
type SimpleTaskValidator struct{}

func (v *SimpleTaskValidator) Validate(task interfaces.Task, execCtx interfaces.ExecutionContext) error {
	return nil // Simple validation - always passes
}

// Example tasks for demonstration
type DataProcessingTask struct {
	*core.BaseTask
	data string
}

func NewDataProcessingTask(id, data string) *DataProcessingTask {
	executor := func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		// Simulate data processing
		time.Sleep(1 * time.Second)
		
		processedData := fmt.Sprintf("Processed: %s", data)
		execCtx.SetData(fmt.Sprintf("%s_result", id), processedData)
		
		return &interfaces.TaskResult{
			Status:    interfaces.TaskCompleted,
			Data:      processedData,
			StartTime: time.Now(),
			EndTime:   time.Now(),
		}
	}
	
	return &DataProcessingTask{
		BaseTask: core.NewBaseTask(id, executor),
		data:     data,
	}
}

type ValidationTask struct {
	*core.BaseTask
}

func NewValidationTask(id string) *ValidationTask {
	executor := func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		// Simulate validation
		time.Sleep(500 * time.Millisecond)
		
		// Check if previous task data exists
		if !execCtx.HasData("process_data_result") {
			return &interfaces.TaskResult{
				Status:    interfaces.TaskFailed,
				Error:     fmt.Errorf("validation failed: missing processed data"),
				StartTime: time.Now(),
				EndTime:   time.Now(),
			}
		}
		
		execCtx.SetData("validation_status", "passed")
		
		return &interfaces.TaskResult{
			Status:    interfaces.TaskCompleted,
			Data:      "Validation passed",
			StartTime: time.Now(),
			EndTime:   time.Now(),
		}
	}
	
	return &ValidationTask{
		BaseTask: core.NewBaseTask(id, executor),
	}
}

type NotificationTask struct {
	*core.BaseTask
}

func NewNotificationTask(id string) *NotificationTask {
	executor := func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		// Simulate sending notification
		time.Sleep(300 * time.Millisecond)
		
		validationStatus, _ := execCtx.GetData("validation_status")
		message := fmt.Sprintf("Workflow completed. Validation: %v", validationStatus)
		
		fmt.Printf("📧 Notification sent: %s\n", message)
		
		return &interfaces.TaskResult{
			Status:    interfaces.TaskCompleted,
			Data:      message,
			StartTime: time.Now(),
			EndTime:   time.Now(),
		}
	}
	
	return &NotificationTask{
		BaseTask: core.NewBaseTask(id, executor),
	}
}

func main() {
	fmt.Println("🚀 Database Workflow Persistence Example")
	fmt.Println("========================================")

	// Set up database configuration
	port, _ := strconv.Atoi(getEnv("DB_PORT", "5432"))
	config := &database.Config{
		Host:     getEnv("DB_HOST", "localhost"),
		Port:     port,
		User:     getEnv("DB_USER", "postgres"),
		Password: getEnv("DB_PASSWORD", "postgres"),
		DBName:   getEnv("DB_NAME", "workflow_db"),
		SSLMode:  getEnv("DB_SSLMODE", "disable"),
	}

	fmt.Printf("📊 Connecting to database: %s@%s:%d/%s\n", config.User, config.Host, config.Port, config.DBName)

	// Create database manager
	dbManager := database.NewManager(config)
	ctx := context.Background()

	// Connect to database with retries
	err := dbManager.WaitForConnection(ctx, 5, 2*time.Second)
	if err != nil {
		log.Fatalf("❌ Failed to connect to database: %v", err)
	}
	defer dbManager.Close()

	fmt.Println("✅ Database connected successfully")

	// Run migrations
	fmt.Println("🔄 Running database migrations...")
	err = dbManager.RunMigrations("../../migrations")
	if err != nil {
		log.Fatalf("❌ Failed to run migrations: %v", err)
	}
	fmt.Println("✅ Migrations completed")

	// Check database health
	if err := dbManager.HealthCheck(ctx); err != nil {
		log.Fatalf("❌ Database health check failed: %v", err)
	}
	fmt.Println("✅ Database health check passed")

	// Create workflow engine components
	workerPool := engine.NewWorkerPool(&engine.WorkerPoolConfig{
		WorkerCount: 4,
		QueueSize:   100,
	})
	workerPool.Start(ctx)
	defer workerPool.Stop()

	// Create simple validator and context factory
	validator := &SimpleTaskValidator{}
	contextFactory := core.NewContextFactory()

	// Create persistent workflow engine
	persistentEngine := engine.NewPersistentWorkflowEngine(
		dbManager.GetDB(),
		workerPool,
		validator,
		contextFactory,
	)

	fmt.Println("🏗️  Building workflow...")

	// Build a data processing workflow
	workflowBuilder := builder.NewWorkflowBuilder()
	workflow, err := workflowBuilder.
		NewWorkflow("data-processing-workflow").
		SetExecutionMode(interfaces.Sequential).
		AddTask(NewDataProcessingTask("process_data", "customer_data.csv")).
		AddTask(NewValidationTask("validate_data"), interfaces.WithDependencies("process_data")).
		AddTask(NewNotificationTask("send_notification"), interfaces.WithDependencies("validate_data")).
		Build()

	if err != nil {
		log.Fatalf("❌ Failed to build workflow: %v", err)
	}

	fmt.Printf("✅ Workflow '%s' built with %d tasks\n", workflow.GetID(), len(workflow.GetTasks()))

	// Create execution context
	execCtx := core.NewExecutionContext(ctx)
	execCtx.SetData("workflow_start_time", time.Now())
	execCtx.SetData("user_id", "user123")

	fmt.Println("\n🔄 Executing workflow with database persistence...")

	// Execute workflow with persistence
	result, dbWorkflow, err := persistentEngine.ExecuteWithPersistence(ctx, workflow, execCtx)
	if err != nil {
		log.Fatalf("❌ Failed to execute workflow: %v", err)
	}

	fmt.Printf("\n📊 Workflow Execution Results:\n")
	fmt.Printf("   Database ID: %s\n", dbWorkflow.ID)
	fmt.Printf("   Status: %s\n", result.Status)
	fmt.Printf("   Duration: %v\n", result.Duration())
	fmt.Printf("   Tasks Executed: %d\n", len(result.TaskResults))

	if result.Error != nil {
		fmt.Printf("   Error: %v\n", result.Error)
	} else {
		fmt.Println("   ✅ All tasks completed successfully")
	}

	// Demonstrate async execution
	fmt.Println("\n🔄 Demonstrating async execution...")

	// Create another workflow for async demo
	asyncWorkflow, err := workflowBuilder.
		Reset().
		NewWorkflow("async-data-processing").
		SetExecutionMode(interfaces.Parallel).
		AddTask(NewDataProcessingTask("process_batch_1", "batch1.csv")).
		AddTask(NewDataProcessingTask("process_batch_2", "batch2.csv")).
		AddTask(NewDataProcessingTask("process_batch_3", "batch3.csv")).
		Build()

	if err != nil {
		log.Fatalf("❌ Failed to build async workflow: %v", err)
	}

	// Execute async with persistence
	resultChan, err := persistentEngine.ExecuteAsyncWithPersistence(ctx, asyncWorkflow, execCtx)
	if err != nil {
		log.Fatalf("❌ Failed to start async workflow: %v", err)
	}

	// Wait for async result
	asyncResult := <-resultChan

	fmt.Printf("\n📊 Async Workflow Results:\n")
	fmt.Printf("   Database ID: %s\n", asyncResult.GetDatabaseID())
	fmt.Printf("   Status: %s\n", asyncResult.Status)
	fmt.Printf("   Duration: %v\n", asyncResult.Duration())
	fmt.Printf("   Tasks Executed: %d\n", len(asyncResult.TaskResults))

	// Demonstrate workflow listing
	fmt.Println("\n📋 Listing workflows from database...")
	workflows, err := persistentEngine.ListWorkflows(ctx, 10, 0)
	if err != nil {
		log.Printf("⚠️  Failed to list workflows: %v", err)
	} else {
		fmt.Printf("   Found %d workflows in database:\n", len(workflows))
		for i, wf := range workflows {
			createdAt := "N/A"
			if wf.CreatedAt.Valid {
				createdAt = wf.CreatedAt.Time.Format("2006-01-02 15:04:05")
			}
			fmt.Printf("   %d. %s (Status: %s, Created: %s)\n",
				i+1, wf.Name, wf.Status, createdAt)
		}
	}

	// Demonstrate workflow restoration
	fmt.Println("\n🔄 Demonstrating workflow restoration...")
	restoredWorkflow, restoredDB, err := persistentEngine.GetWorkflowFromDB(ctx, dbWorkflow.ID)
	if err != nil {
		log.Printf("⚠️  Failed to restore workflow: %v", err)
	} else {
		fmt.Printf("   ✅ Restored workflow '%s' from database\n", restoredWorkflow.GetID())
		fmt.Printf("   Database Status: %s\n", restoredDB.Status)
		fmt.Printf("   Tasks Count: %d\n", len(restoredWorkflow.GetTasks()))
	}

	// Show database statistics
	fmt.Println("\n📈 Database Connection Statistics:")
	stats := dbManager.Stats()
	fmt.Printf("   Open Connections: %d\n", stats.OpenConnections)
	fmt.Printf("   In Use: %d\n", stats.InUse)
	fmt.Printf("   Idle: %d\n", stats.Idle)
	fmt.Printf("   Max Open: %d\n", stats.MaxOpenConnections)

	fmt.Println("\n🎉 Database workflow persistence example completed!")
}

// getEnv gets environment variable with fallback
func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}