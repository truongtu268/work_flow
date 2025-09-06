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
	// Create workflow engine using factory (will use database if env vars are set)
	factory := &engine.WorkflowEngineFactory{}
	workflowEngine, err := factory.CreateDefaultEngine()
	if err != nil {
		log.Fatalf("Failed to create workflow engine: %v", err)
	}

	ctx := context.Background()
	contextFactory := core.NewContextFactory()

	fmt.Println("=== Dynamic Workflow Examples ===")

	// Example 1: Simple Sequential Flow
	runSimpleSequentialFlow(ctx, workflowEngine, contextFactory)

	// Example 2: Conditional Branching
	runConditionalBranchingFlow(ctx, workflowEngine, contextFactory)

	// Example 3: Parallel Processing with Join
	runParallelProcessingFlow(ctx, workflowEngine, contextFactory)

	// Example 4: Complex Dynamic Flow
	runComplexDynamicFlow(ctx, workflowEngine, contextFactory)
}

// Example 1: Simple Sequential Flow
func runSimpleSequentialFlow(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	fmt.Println("\n--- Simple Sequential Flow ---")

	// Create tasks with dynamic next steps
	initTask := core.SimpleTask("init", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Initializing...")
		execCtx.SetData("initialized", true)
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Initialization complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "process", IsParallel: false},
			},
		}
	})

	processTask := core.SimpleTask("process", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Processing data...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Processing complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "finalize", IsParallel: false},
			},
		}
	})

	finalizeTask := core.SimpleTask("finalize", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Finalizing...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "All done!",
		}
	})

	// Build workflow using single AddTask method
	workflow, err := builder.NewWorkflowBuilder().
		NewWorkflow("simple-sequential").
		SetExecutionMode(interfaces.Sequential).
		AddTask(initTask).
		AddTask(processTask).
		AddTask(finalizeTask).
		Build()

	if err != nil {
		log.Printf("Error building workflow: %v", err)
		return
	}

	// Execute workflow
	execCtx := contextFactory.CreateContext(ctx, nil)
	result := engine.Execute(ctx, workflow, execCtx)
	fmt.Printf("Sequential workflow completed with status: %s\n", result.Status)
}

// Example 2: Conditional Branching
func runConditionalBranchingFlow(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	fmt.Println("\n--- Conditional Branching Flow ---")

	// Decision task that branches based on condition
	decisionTask := core.SimpleTask("decision", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Making decision...")
		
		// Simulate decision logic
		isSuccess := time.Now().Unix()%2 == 0
		execCtx.SetData("decision_result", isSuccess)
		
		var nextSteps []interfaces.NextStep
		if isSuccess {
			fmt.Println("Decision: SUCCESS path")
			nextSteps = []interfaces.NextStep{
				{TaskID: "success-handler", IsParallel: false},
			}
		} else {
			fmt.Println("Decision: ERROR path")
			nextSteps = []interfaces.NextStep{
				{TaskID: "error-handler", IsParallel: false},
			}
		}
		
		return &interfaces.TaskResult{
			Status:    interfaces.TaskCompleted,
			Data:      fmt.Sprintf("Decision made: %v", isSuccess),
			NextSteps: nextSteps,
		}
	})

	successTask := core.SimpleTask("success-handler", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Handling success case...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Success handled",
			NextSteps: []interfaces.NextStep{
				{TaskID: "cleanup", IsParallel: false},
			},
		}
	})

	errorTask := core.SimpleTask("error-handler", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Handling error case...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Error handled",
			NextSteps: []interfaces.NextStep{
				{TaskID: "cleanup", IsParallel: false},
			},
		}
	})

	cleanupTask := core.SimpleTask("cleanup", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Cleaning up...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Cleanup complete",
		}
	})

	// Build workflow
	workflow, err := builder.NewWorkflowBuilder().
		NewWorkflow("conditional-branching").
		SetExecutionMode(interfaces.Mixed).
		AddTask(decisionTask).
		AddTask(successTask).
		AddTask(errorTask).
		AddTask(cleanupTask).
		Build()

	if err != nil {
		log.Printf("Error building workflow: %v", err)
		return
	}

	// Execute workflow
	execCtx := contextFactory.CreateContext(ctx, nil)
	result := engine.Execute(ctx, workflow, execCtx)
	fmt.Printf("Conditional workflow completed with status: %s\n", result.Status)
}

// Example 3: Parallel Processing with Join
func runParallelProcessingFlow(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	fmt.Println("\n--- Parallel Processing Flow ---")

	// Starter task that triggers parallel processing
	starterTask := core.SimpleTask("starter", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Starting parallel processing...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Ready for parallel processing",
			NextSteps: []interfaces.NextStep{
				{TaskID: "worker-1", IsParallel: true},
				{TaskID: "worker-2", IsParallel: true},
				{TaskID: "worker-3", IsParallel: true},
			},
		}
	})

	// Parallel worker tasks
	worker1 := core.SimpleTask("worker-1", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Worker 1 processing...")
		time.Sleep(100 * time.Millisecond)
		execCtx.SetData("worker1_result", "Worker 1 done")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Worker 1 complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "aggregator", IsParallel: false},
			},
		}
	})

	worker2 := core.SimpleTask("worker-2", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Worker 2 processing...")
		time.Sleep(150 * time.Millisecond)
		execCtx.SetData("worker2_result", "Worker 2 done")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Worker 2 complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "aggregator", IsParallel: false},
			},
		}
	})

	worker3 := core.SimpleTask("worker-3", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Worker 3 processing...")
		time.Sleep(120 * time.Millisecond)
		execCtx.SetData("worker3_result", "Worker 3 done")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Worker 3 complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "aggregator", IsParallel: false},
			},
		}
	})

	// Aggregator task that waits for all workers
	aggregatorTask := core.SimpleTask("aggregator", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Aggregating results...")
		
		// Check if all workers completed
		worker1Result, _ := execCtx.GetData("worker1_result")
		worker2Result, _ := execCtx.GetData("worker2_result")
		worker3Result, _ := execCtx.GetData("worker3_result")
		
		fmt.Printf("Aggregated: %v, %v, %v\n", worker1Result, worker2Result, worker3Result)
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "All results aggregated",
		}
	})

	// Build workflow
	workflow, err := builder.NewWorkflowBuilder().
		NewWorkflow("parallel-processing").
		SetExecutionMode(interfaces.Parallel).
		AddTask(starterTask).
		AddTask(worker1).
		AddTask(worker2).
		AddTask(worker3).
		AddTask(aggregatorTask).
		Build()

	if err != nil {
		log.Printf("Error building workflow: %v", err)
		return
	}

	// Execute workflow
	execCtx := contextFactory.CreateContext(ctx, nil)
	result := engine.Execute(ctx, workflow, execCtx)
	fmt.Printf("Parallel workflow completed with status: %s\n", result.Status)
}

// Example 4: Complex Dynamic Flow
func runComplexDynamicFlow(ctx context.Context, engine interfaces.WorkflowEngine, contextFactory interfaces.ContextFactory) {
	fmt.Println("\n--- Complex Dynamic Flow ---")

	// Data preparation task
	dataPrepTask := core.SimpleTask("data-prep", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Preparing data...")
		
		// Simulate data size determination
		dataSize := time.Now().Unix() % 3 // 0, 1, or 2
		execCtx.SetData("data_size", dataSize)
		
		var nextSteps []interfaces.NextStep
		switch dataSize {
		case 0:
			fmt.Println("Small dataset - single processor")
			nextSteps = []interfaces.NextStep{
				{TaskID: "single-processor", IsParallel: false},
			}
		case 1:
			fmt.Println("Medium dataset - dual processors")
			nextSteps = []interfaces.NextStep{
				{TaskID: "processor-a", IsParallel: true},
				{TaskID: "processor-b", IsParallel: true},
			}
		default:
			fmt.Println("Large dataset - multiple processors")
			nextSteps = []interfaces.NextStep{
				{TaskID: "processor-a", IsParallel: true},
				{TaskID: "processor-b", IsParallel: true},
				{TaskID: "processor-c", IsParallel: true},
			}
		}
		
		return &interfaces.TaskResult{
			Status:    interfaces.TaskCompleted,
			Data:      fmt.Sprintf("Data prepared for size: %d", dataSize),
			NextSteps: nextSteps,
		}
	})

	// Single processor for small data
	singleProcessor := core.SimpleTask("single-processor", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Single processor handling small data...")
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Small data processed",
			NextSteps: []interfaces.NextStep{
				{TaskID: "final-report", IsParallel: false},
			},
		}
	})

	// Multiple processors for larger data
	processorA := core.SimpleTask("processor-a", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Processor A working...")
		time.Sleep(100 * time.Millisecond)
		execCtx.SetData("processor_a_done", true)
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Processor A complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "final-report", IsParallel: false},
			},
		}
	})

	processorB := core.SimpleTask("processor-b", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Processor B working...")
		time.Sleep(120 * time.Millisecond)
		execCtx.SetData("processor_b_done", true)
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Processor B complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "final-report", IsParallel: false},
			},
		}
	})

	processorC := core.SimpleTask("processor-c", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Processor C working...")
		time.Sleep(90 * time.Millisecond)
		execCtx.SetData("processor_c_done", true)
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Processor C complete",
			NextSteps: []interfaces.NextStep{
				{TaskID: "final-report", IsParallel: false},
			},
		}
	})

	// Final report task
	finalReportTask := core.SimpleTask("final-report", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
		fmt.Println("Generating final report...")
		
		dataSize, _ := execCtx.GetData("data_size")
		fmt.Printf("Final report for data size: %v\n", dataSize)
		
		return &interfaces.TaskResult{
			Status: interfaces.TaskCompleted,
			Data:   "Final report generated",
		}
	})

	// Build workflow
	workflow, err := builder.NewWorkflowBuilder().
		NewWorkflow("complex-dynamic").
		SetExecutionMode(interfaces.Mixed).
		AddTask(dataPrepTask).
		AddTask(singleProcessor).
		AddTask(processorA).
		AddTask(processorB).
		AddTask(processorC).
		AddTask(finalReportTask).
		Build()

	if err != nil {
		log.Printf("Error building workflow: %v", err)
		return
	}

	// Execute workflow
	execCtx := contextFactory.CreateContext(ctx, nil)
	result := engine.Execute(ctx, workflow, execCtx)
	fmt.Printf("Complex dynamic workflow completed with status: %s\n", result.Status)
}