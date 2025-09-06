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
	fmt.Println("🚀 Starting Default Workflow Engine Example...")

	// Create factory
	factory := &engine.WorkflowEngineFactory{}

	// Create default engine (will use database if env vars are set, otherwise in-memory)
	workflowEngine, err := factory.CreateDefaultEngine()
	if err != nil {
		log.Fatalf("❌ Failed to create workflow engine: %v", err)
	}

	fmt.Println("✅ Workflow engine created successfully")

	// Create a simple task
	task1 := core.SimpleTask("hello-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("👋 Hello from workflow task!")
		execCtx.SetData("greeting", "Hello World")
		return &interfaces.TaskResult{
			Status:    interfaces.TaskCompleted,
			Data:      "Task completed successfully",
			StartTime: time.Now(),
			EndTime:   time.Now(),
		}
	})

	task2 := core.SimpleTask("goodbye-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		greeting, _ := execCtx.GetData("greeting")
		fmt.Printf("👋 %s! Goodbye from workflow task!\n", greeting)
		return &interfaces.TaskResult{
			Status:    interfaces.TaskCompleted,
			Data:      "Goodbye task completed",
			StartTime: time.Now(),
			EndTime:   time.Now(),
		}
	})

	// Build workflow
	workflowBuilder := builder.NewWorkflowBuilder()
	workflow, err := workflowBuilder.
		NewWorkflow("default-engine-example").
		SetExecutionMode(interfaces.Sequential).
		AddTask(task1).
		AddTask(task2, interfaces.WithDependencies("hello-task")).
		Build()

	if err != nil {
		log.Fatalf("❌ Failed to build workflow: %v", err)
	}

	fmt.Printf("✅ Workflow '%s' built with %d tasks\n", workflow.GetID(), len(workflow.GetTasks()))

	// Create execution context
	ctx := context.Background()
	contextFactory := core.NewContextFactory()
	execCtx := contextFactory.CreateContext(ctx, map[string]interface{}{
		"user_id": "example-user",
		"start_time": time.Now(),
	})

	fmt.Println("\n🔄 Executing workflow...")

	// Execute workflow
	result := workflowEngine.Execute(ctx, workflow, execCtx)

	if result.IsSuccess() {
		fmt.Printf("✅ Workflow completed successfully in %v\n", result.EndTime.Sub(result.StartTime))
		fmt.Printf("📊 Executed %d tasks\n", len(result.TaskResults))
	} else {
		fmt.Printf("❌ Workflow failed: %v\n", result.Error)
	}

	fmt.Println("\n🎉 Default engine example completed!")
}