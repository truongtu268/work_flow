# Workflow Management System

A robust, concurrent workflow management system built in Go that supports both synchronous and parallel task execution using worker pools and Go's concurrency patterns.

## Features

- **SOLID Principles**: Clean architecture with well-defined interfaces and separation of concerns
- **Concurrency Patterns**: Worker pool implementation for efficient task execution
- **Execution Modes**: Sequential, Parallel, and Mixed execution strategies
- **Dependency Management**: Task dependency resolution with cycle detection
- **Error Handling**: Comprehensive error handling with retry policies
- **Context Management**: Execution context with dependency injection support
- **Fluent API**: Builder pattern for easy workflow construction
- **Thread-Safe**: Concurrent execution with proper synchronization

## Architecture

### Core Components

1. **Interfaces** (`pkg/interfaces/`)
   - `Task`: Core task interface with execution logic
   - `Workflow`: Collection of tasks with execution strategy
   - `WorkflowEngine`: Orchestrates workflow execution
   - `ExecutionContext`: Manages shared state and dependencies
   - `WorkerPool`: Manages concurrent task execution

2. **Engine** (`pkg/engine/`)
   - `WorkerPool`: Implements worker pool pattern with goroutines
   - `Worker`: Individual worker for task execution
   - `WorkflowEngine`: Main execution engine with different strategies

3. **Core** (`pkg/core/`)
   - `BaseTask`: Base implementation of Task interface
   - `WorkflowImpl`: Concrete workflow implementation
   - `ExecutionContext`: Context management with DI support

4. **Builder** (`pkg/builder/`)
   - `WorkflowBuilder`: Fluent API for workflow construction

## Quick Start

### Installation

```bash
go mod init your-project
go get workflow
```

### Basic Usage

```go
package main

import(
    "context"
    "fmt"
    "time"
    "workflow/pkg/builder"
    "workflow/pkg/core"
    "workflow/pkg/engine"
    "workflow/pkg/interfaces"
)

func main() {
    // Create worker pool and engine
    workerPool := engine.NewWorkerPool(engine.DefaultWorkerPoolConfig())
    contextFactory := core.NewContextFactory()
    workflowEngine := engine.NewWorkflowEngine(workerPool, nil, contextFactory)
    
    // Start worker pool
    ctx := context.Background()
    workerPool.Start(ctx)
    defer workerPool.Stop()
    
    // Create tasks with dynamic next steps
    task1 := core.SimpleTask("task1", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
        fmt.Println("Executing Task 1")
        time.Sleep(100 * time.Millisecond)
        return &interfaces.TaskResult{
            Status: interfaces.TaskCompleted,
            Data:   "Task 1 completed",
            NextSteps: []interfaces.NextStep{
                {TaskID: "task2", IsParallel: false},
            },
        }
    })
    
    task2 := core.SimpleTask("task2", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
        fmt.Println("Executing Task 2")
        time.Sleep(100 * time.Millisecond)
        return &interfaces.TaskResult{
            Status: interfaces.TaskCompleted,
            Data:   "Task 2 completed",
        }
    })
    
    // Build workflow using single AddTask method
    workflow, err := builder.NewWorkflowBuilder().
        NewWorkflow("example-workflow").
        AddTask(task1).
        AddTask(task2).
        Build()
    
    if err != nil {
        panic(err)
    }
    
    // Execute workflow
    execCtx := contextFactory.CreateContext(ctx, nil)
    result := workflowEngine.Execute(ctx, workflow, execCtx)
    
    fmt.Printf("Workflow completed with status: %s\n", result.Status)
}
```

## Execution Modes

### Dynamic Execution
Tasks determine their next steps dynamically during execution, allowing for flexible workflow patterns.

#### Sequential Flow
```go
task1 := core.SimpleTask("task1", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
    // Task logic here
    return &interfaces.TaskResult{
        Status: interfaces.TaskCompleted,
        NextSteps: []interfaces.NextStep{
            {TaskID: "task2", IsParallel: false}, // Sequential next step
        },
    }
})
```

#### Parallel Flow
```go
task1 := core.SimpleTask("task1", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
    // Task logic here
    return &interfaces.TaskResult{
        Status: interfaces.TaskCompleted,
        NextSteps: []interfaces.NextStep{
            {TaskID: "task2", IsParallel: true},  // Parallel execution
            {TaskID: "task3", IsParallel: true},  // Parallel execution
        },
    }
})
```

#### Conditional Branching
```go
task1 := core.SimpleTask("decision", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
    // Decision logic
    if someCondition {
        return &interfaces.TaskResult{
            Status: interfaces.TaskCompleted,
            NextSteps: []interfaces.NextStep{
                {TaskID: "success-handler", IsParallel: false},
            },
        }
    } else {
        return &interfaces.TaskResult{
            Status: interfaces.TaskCompleted,
            NextSteps: []interfaces.NextStep{
                {TaskID: "error-handler", IsParallel: false},
            },
        }
    }
})
```

### Execution Mode Settings

- **Sequential**: Tasks follow a strict sequential order based on next steps
- **Parallel**: Tasks can execute in parallel when specified in next steps
- **Mixed**: Combines both sequential and parallel execution patterns

## Task Types

### Simple Task
```go
task := core.SimpleTask("my-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
    // Task logic here
    return &interfaces.TaskResult{
        Status: interfaces.TaskCompleted,
        Data:   "result",
    }
})
```

### Sequential Task
```go
task := core.SequentialTask("sequential-task", func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
    // This task will not run in parallel with others
    return &interfaces.TaskResult{Status: interfaces.TaskCompleted}
})
```

### Dependent Task
```go
task := core.DependentTask("dependent-task", []string{"dependency1", "dependency2"}, func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult {
    // This task will wait for dependency1 and dependency2 to complete
    return &interfaces.TaskResult{Status: interfaces.TaskCompleted}
})
```

## Worker Pool Configuration

```go
config := &engine.WorkerPoolConfig{
    WorkerCount:   20,                    // Number of worker goroutines
    QueueSize:     200,                   // Task queue buffer size
    TaskTimeout:   60 * time.Second,      // Maximum task execution time
    ShutdownDelay: 10 * time.Second,      // Graceful shutdown timeout
}

workerPool := engine.NewWorkerPool(config)
```

## Error Handling and Retry

```go
task := core.NewBaseTask("retry-task", executor).
    SetRetryPolicy(interfaces.RetryPolicy{
        MaxRetries: 3,
        Delay:      2 * time.Second,
        Backoff:    interfaces.ExponentialBackoff,
    })
```

## Context and Data Sharing

```go
// Set data in context
execCtx.SetData("shared-data", "some value")

// Get data in another task
if data, exists := execCtx.GetData("shared-data"); exists {
    fmt.Printf("Received: %v\n", data)
}

// Register services for dependency injection
execCtx.RegisterService(reflect.TypeOf((*MyService)(nil)).Elem(), myServiceInstance)

// Get service in task
service, err := execCtx.GetService(reflect.TypeOf((*MyService)(nil)).Elem())
```

## Advanced Features

### Async Execution
```go
resultChan := workflowEngine.ExecuteAsync(ctx, workflow, execCtx)
// Do other work...
result := <-resultChan
```

### Workflow Cancellation
```go
err := workflowEngine.Cancel("workflow-id")
```

### Status Monitoring
```go
status, err := workflowEngine.GetStatus("workflow-id")
```

### Conditional Tasks
```go
builder.NewWorkflowBuilder().
    AddConditionalTask(task, func(execCtx interfaces.ExecutionContext) bool {
        // Return true to execute task, false to skip
        return execCtx.HasData("condition-met")
    })
```

## Design Principles

### SOLID Principles

1. **Single Responsibility**: Each component has a single, well-defined purpose
2. **Open/Closed**: Extensible through interfaces without modifying existing code
3. **Liskov Substitution**: Implementations can be substituted without breaking functionality
4. **Interface Segregation**: Small, focused interfaces rather than large monolithic ones
5. **Dependency Inversion**: High-level modules depend on abstractions, not concretions

### CLEAN Architecture

- **Entities**: Core business logic in interfaces
- **Use Cases**: Workflow execution logic in engine
- **Interface Adapters**: Builder patterns and concrete implementations
- **Frameworks**: Go's concurrency primitives and standard library

### DRY Principle

- Common task functionality in `BaseTask`
- Shared execution context logic
- Reusable worker pool implementation
- Generic interfaces for extensibility

## Concurrency Patterns

### Worker Pool Pattern
- Fixed number of worker goroutines
- Buffered channel for task queue
- Graceful shutdown with context cancellation

### Fan-out/Fan-in
- Distribute tasks across multiple workers (fan-out)
- Collect results from all workers (fan-in)

### Pipeline Pattern
- Sequential task execution with data flow
- Each stage processes and passes data to next stage

## Testing

```bash
go test ./...
```

### Workflow Builder

The workflow builder provides a fluent API for constructing workflows with dynamic execution paths:

```go
workflow, err := builder.NewWorkflowBuilder().
    NewWorkflow("my-workflow").
    SetExecutionMode(interfaces.Mixed).
    AddTask(initTask).
    AddTask(processTask).
    AddTask(worker1).
    AddTask(worker2).
    AddTask(worker3).
    AddTask(aggregateTask).
    AddTask(finalizeTask).
    Build()
```

#### Builder Methods

- `NewWorkflow(name)`: Creates a new workflow with the given name
- `SetExecutionMode(mode)`: Sets the execution mode (Sequential, Parallel, Mixed)
- `AddTask(task, options...)`: Adds a task with optional configuration
- `Build()`: Builds and validates the workflow

#### Task Options

You can configure tasks using functional options:

```go
// Add task with dependencies
workflow.AddTask(task, core.WithDependencies("task1", "task2"))

// Add task with default next steps
workflow.AddTask(task, core.WithNextSteps(
    interfaces.NextStep{TaskID: "next-task", IsParallel: false},
))
```

## Examples

See the `examples/` directory for complete working examples:

- `dynamic_workflow.go`: Demonstrates the new flexible workflow approach with:
  - Simple sequential flows
  - Conditional branching based on runtime decisions
  - Parallel processing with result aggregation
  - Complex dynamic flows with multiple execution paths

Run the examples:
```bash
go run examples/dynamic_workflow.go
```

## Contributing

1. Follow Go coding standards
2. Maintain SOLID principles
3. Add tests for new features
4. Update documentation

## License

MIT License