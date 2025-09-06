# Workflow Engine Architecture Documentation

This document provides a comprehensive overview of the workflow engine architecture, including system diagrams, sequence diagrams, and component interactions.

## Table of Contents

1. [Overview](#overview)
2. [Package Structure](#package-structure)
3. [System Architecture](#system-architecture)
4. [Component Diagrams](#component-diagrams)
5. [Sequence Diagrams](#sequence-diagrams)
6. [Data Flow](#data-flow)
7. [Design Patterns](#design-patterns)

## Overview

The workflow engine is a robust, database-backed system designed to execute complex workflows with support for:
- Sequential, parallel, and mixed execution modes
- Database persistence and state management
- Asynchronous execution and retriggering
- Timeout handling and error recovery
- Worker pool management

## Package Structure

```
pkg/
├── ARCHITECTURE.md   # This architecture documentation
├── builder/          # Workflow construction and validation
│   └── workflow_builder.go
├── core/            # Core domain models and implementations
│   ├── context.go   # Execution context management
│   ├── task.go      # Task implementations
│   └── workflow.go  # Workflow implementations
├── database/        # Database configuration and management
│   ├── config.go    # Database configuration
│   └── manager.go   # Database connection management
├── db/             # Generated database models and queries (SQLC)
│   ├── db.go        # Database connection interface
│   ├── models.go    # Generated data models
│   ├── querier.go   # Query interface
│   └── workflows.sql.go # Generated SQL queries
├── engine/         # Workflow execution engines
│   ├── factory.go   # Engine factory with auto-detection
│   ├── persistent_workflow_engine.go # Database-backed engine
│   ├── worker.go    # Individual worker implementation
│   ├── worker_pool.go # Worker pool management
│   └── workflow_engine.go # Core workflow engine
├── interfaces/     # Interface definitions and contracts
│   ├── context.go   # ExecutionContext and ServiceRegistry interfaces
│   ├── task.go      # Task, TaskResult, and retry policy interfaces
│   └── workflow.go  # Workflow, WorkflowEngine, and builder interfaces
└── repository/     # Data access layer
    └── workflow_repository.go # Workflow persistence and restoration
```

## System Architecture

```mermaid
graph TB
    subgraph "Client Layer"
        CLI[CLI Applications]
        API[REST API]
        SDK[Go SDK]
    end

    subgraph "Engine Layer"
        Factory[Engine Factory]
        WE[Workflow Engine]
        PWE[Persistent Workflow Engine]
        WP[Worker Pool]
    end

    subgraph "Core Layer"
        WB[Workflow Builder]
        Task[Task]
        Workflow[Workflow]
        Context[Execution Context]
    end

    subgraph "Data Layer"
        Repo[Workflow Repository]
        DB[(Database)]
        Cache[(Cache)]
    end

    subgraph "Infrastructure"
        DBM[Database Manager]
        Config[Configuration]
    end

    CLI --> Factory
    API --> Factory
    SDK --> Factory
    
    Factory --> WE
    Factory --> PWE
    Factory --> WP
    
    WE --> WB
    WE --> Task
    WE --> Workflow
    WE --> Context
    
    PWE --> Repo
    PWE --> WE
    
    Repo --> DB
    Repo --> Cache
    
    Factory --> DBM
    Factory --> Config
    
    DBM --> DB
```

## Component Diagrams

### Core Components

```mermaid
classDiagram
    class WorkflowEngine {
        <<interface>>
        +Execute(ctx, workflow, execCtx) WorkflowResult
        +ExecuteAsync(ctx, workflow, execCtx) chan WorkflowResult
        +Cancel(workflowID) error
        +GetStatus(workflowID) WorkflowStatus
        +SetWorkerPoolSize(size)
        +GetWorkerPoolSize() int
    }
    
    class WorkflowEngineImpl {
        -workerPool WorkerPool
        -runningFlows map[string]*runningWorkflow
        -validator TaskValidator
        -contextFactory ContextFactory
        -joinTrackers map[string]*joinStepTracker
        +Execute(ctx, workflow, execCtx) WorkflowResult
        +ExecuteAsync(ctx, workflow, execCtx) chan WorkflowResult
        -executeSequential()
        -executeParallel()
        -executeMixed()
        -executeDynamicPath()
    }
    
    class PersistentWorkflowEngine {
        -WorkflowEngineImpl
        -repository WorkflowRepository
        +ExecuteWithPersistence(ctx, workflow, execCtx) (WorkflowResult, DBWorkflow, error)
        +ExecuteAsyncWithPersistence(ctx, workflow, execCtx) chan PersistentWorkflowResult
        +GetWorkflowFromDB(ctx, id) (Workflow, DBWorkflow, error)
        +GetWorkflowByNameFromDB(ctx, name) (Workflow, DBWorkflow, error)
        +ResumeWorkflow(ctx, id, execCtx) WorkflowResult
        +ListWorkflows(ctx, limit, offset) []DBWorkflow
        +ListWorkflowsByStatus(ctx, status, limit, offset) []DBWorkflow
        +DeleteWorkflow(ctx, id) error
    }
    
    class WorkflowEngineFactory {
        +CreateDefaultEngine() WorkflowEngine
        +CreatePersistentEngine() PersistentWorkflowEngine
        +CreateInMemoryEngine() WorkflowEngine
        +CreateDefaultEngineWithConfig(config) WorkflowEngine
        -isDatabaseConfigured() bool
        -getDatabaseConfig() Config
    }
    
    class WorkflowBuilder {
        <<interface>>
        +NewWorkflow(id) WorkflowBuilder
        +SetExecutionMode(mode) WorkflowBuilder
        +AddTask(task, options) WorkflowBuilder
        +Build() (Workflow, error)
        +Reset() WorkflowBuilder
        +GetErrors() []error
    }
    
    class WorkerPool {
        <<interface>>
        +Start(ctx)
        +Stop()
        +Submit(task, execCtx) chan TaskResult
        +SubmitBatch(tasks, execCtx) chan map[string]TaskResult
        +GetWorkerCount() int
        +GetQueueSize() int
        +IsRunning() bool
    }
    
    class WorkflowRepository {
        -queries *db.Queries
        +SaveWorkflow(ctx, workflow) (*db.Workflow, error)
        +GetWorkflow(ctx, id) (*db.Workflow, error)
        +GetWorkflowByName(ctx, name) (*db.Workflow, error)
        +UpdateWorkflowExecution(ctx, id, status, startTime, endTime, error) (*db.Workflow, error)
        +RestoreWorkflow(ctx, dbWorkflow) (Workflow, error)
        +ListWorkflows(ctx, limit, offset) ([]db.Workflow, error)
        +ListWorkflowsByStatus(ctx, status, limit, offset) ([]db.Workflow, error)
        +DeleteWorkflow(ctx, id) error
    }
    
    WorkflowEngine <|.. WorkflowEngineImpl
    WorkflowEngineImpl <|-- PersistentWorkflowEngine
    PersistentWorkflowEngine --> WorkflowRepository
    WorkflowEngineImpl --> WorkerPool
    WorkflowEngineFactory --> WorkflowEngine
    WorkflowEngineFactory --> PersistentWorkflowEngine
    WorkflowRepository --> Database
```

### Interface Hierarchy

```mermaid
classDiagram
    class Task {
        <<interface>>
        +Execute(ctx, execCtx) TaskResult
        +GetID() string
        +GetDependencies() []string
        +CanRunParallel() bool
        +GetTimeout() Duration
        +GetRetryPolicy() RetryPolicy
        +GetDefaultNextSteps() []NextStep
        +SetDefaultNextSteps(steps)
        +GetFailurePolicy() *FailurePolicy
        +SetFailurePolicy(policy)
    }
    
    class TaskResult {
        +Status TaskStatus
        +Data interface{}
        +Error error
        +NextSteps []NextStep
        +StartTime Time
        +EndTime Time
        +RetryCount int
        +FailurePolicy *FailurePolicy
        +GetNextTasks() []string
        +IsFailure() bool
        +IsSuccess() bool
        +ShouldRetry() bool
        +ShouldFailWorkflow() bool
        +GetFailureNextSteps() []NextStep
    }
    
    class Workflow {
        <<interface>>
        +GetID() string
        +GetTasks() []Task
        +AddTask(task) error
        +RemoveTask(taskID) error
        +GetExecutionMode() ExecutionMode
        +SetExecutionMode(mode)
        +GetTimeout() Duration
        +SetTimeout(timeout)
        +Validate() error
    }
    
    class ExecutionContext {
        <<interface>>
        +GetData(key) (interface{}, bool)
        +SetData(key, value)
        +HasData(key) bool
        +GetService(serviceType) (interface{}, error)
        +RegisterService(serviceType, instance) error
        +GetMetadata() map[string]interface{}
        +CreateChildContext() ExecutionContext
        +GetContext() context.Context
        +WithCancel() (ExecutionContext, CancelFunc)
        +WithTimeout(timeout) (ExecutionContext, CancelFunc)
    }
    
    class WorkflowResult {
        +Status WorkflowStatus
        +TaskResults map[string]*TaskResult
        +StartTime Time
        +EndTime Time
        +Error error
        +IsSuccess() bool
        +Duration() Duration
    }
    
    class NextStep {
        +TaskID string
        +Condition func(*TaskResult, ExecutionContext) bool
        +IsParallel bool
        +IsJoinStep bool
    }
    
    class FailurePolicy {
        +Action FailureAction
        +MaxRetries int
        +RetryDelay Duration
        +OnFailure []NextStep
    }
    
    class RetryPolicy {
        +MaxRetries int
        +Delay Duration
        +Backoff BackoffStrategy
    }
    
    Task --> TaskResult : returns
    Task --> NextStep : defines
    Task --> FailurePolicy : has
    Task --> RetryPolicy : has
    Workflow --> Task : contains
    WorkflowEngine --> WorkflowResult : returns
    TaskResult --> NextStep : contains
    FailurePolicy --> NextStep : contains
```

## Sequence Diagrams

### Workflow Creation and Execution

```mermaid
sequenceDiagram
    participant Client
    participant Factory as WorkflowEngineFactory
    participant Engine as WorkflowEngine
    participant Builder as Workflow Builder
    participant Pool as Worker Pool
    participant DB as Database
    participant DBMgr as Database Manager
    
    Note over Client,DB: Engine Creation with Auto-Detection
    Client->>Factory: CreateDefaultEngine()
    Factory->>Factory: isDatabaseConfigured()
    Factory->>Factory: Check env vars (DB_HOST, DB_PORT, etc.)
    
    alt Database Configured
        Factory->>Factory: getDatabaseConfig()
        Factory->>DBMgr: NewManager(config)
        Factory->>DBMgr: WaitForConnection(ctx, 5, 2s)
        Factory->>DBMgr: RunMigrations("../../migrations")
        Factory->>Factory: Create PersistentWorkflowEngine
        Factory->>Pool: NewWorkerPool(config)
        Factory->>Pool: Start(ctx)
        Factory-->>Client: Return PersistentWorkflowEngine
    else No Database
        Factory->>Factory: Create WorkflowEngineImpl
        Factory->>Pool: NewWorkerPool(config)
        Factory->>Pool: Start(ctx)
        Factory-->>Client: Return WorkflowEngineImpl
    end
    
    Note over Client,Pool: Workflow Building and Execution
    Client->>Builder: NewWorkflow("order-process")
    Client->>Builder: AddTask(initTask, WithDependencies(...))
    Client->>Builder: AddTask(validateTask, WithNextSteps(...))
    Client->>Builder: SetExecutionMode(Sequential)
    Client->>Builder: Build()
    Builder->>Builder: Validate workflow structure
    Builder-->>Client: Return workflow
    
    Client->>Engine: Execute(ctx, workflow, execCtx)
    Engine->>Engine: Validate workflow
    
    alt Sequential Execution
        Engine->>Engine: executeSequential()
        Engine->>Engine: findStartingTasks()
        loop For each task in dynamic path
            Engine->>Pool: Submit(task, execCtx)
            Pool->>Pool: Execute task with retry logic
            Pool-->>Engine: TaskResult with NextSteps
            Engine->>Engine: executeDynamicPath(nextTasks)
        end
    else Parallel Execution
        Engine->>Engine: executeParallel()
        Engine->>Pool: SubmitBatch(tasks, execCtx)
        Pool-->>Engine: Map of task results
    end
    
    Engine-->>Client: WorkflowResult
```

### Persistent Workflow with Retriggering

```mermaid
sequenceDiagram
    participant Client
    participant PEngine as PersistentWorkflowEngine
    participant Repo as WorkflowRepository
    participant DB as Database
    participant External as External Service
    
    Note over Client,DB: Initial Workflow Execution with Persistence
    Client->>PEngine: ExecuteWithPersistence(ctx, workflow, execCtx)
    PEngine->>Repo: SaveWorkflow(ctx, workflow)
    Repo->>DB: INSERT INTO workflows (id, name, definition, status, created_at)
    Repo-->>PEngine: Return db.Workflow
    
    PEngine->>Repo: UpdateWorkflowExecution(ctx, id, "running", startTime, nil, nil)
    Repo->>DB: UPDATE workflows SET status='running', started_at=now()
    
    PEngine->>PEngine: WorkflowEngineImpl.Execute(ctx, workflow, execCtx)
    Note over PEngine: Execute with dynamic path following
    PEngine->>PEngine: executeSequential/Parallel/Mixed based on mode
    
    alt Workflow Completes Successfully
        PEngine->>Repo: UpdateWorkflowExecution(ctx, id, "completed", startTime, endTime, nil)
        Repo->>DB: UPDATE workflows SET status='completed', completed_at=now()
        PEngine-->>Client: (WorkflowResult, db.Workflow, nil)
    else Workflow Fails
        PEngine->>Repo: UpdateWorkflowExecution(ctx, id, "failed", startTime, endTime, errorMsg)
        Repo->>DB: UPDATE workflows SET status='failed', error_message=error
        PEngine-->>Client: (WorkflowResult, db.Workflow, nil)
    else Workflow Pending (Async Operation)
        PEngine->>Repo: UpdateWorkflowExecution(ctx, id, "pending", startTime, nil, nil)
        Repo->>DB: UPDATE workflows SET status='pending'
        PEngine-->>Client: (WorkflowResult, db.Workflow, nil)
    end
    
    Note over External: External Async Operation Completes
    External->>External: Process payment/API call/etc.
    External->>Client: Webhook notification or polling result
    
    Note over Client,DB: Workflow Retriggering from Database
    Client->>PEngine: GetWorkflowFromDB(ctx, workflowID)
    PEngine->>Repo: GetWorkflow(ctx, workflowID)
    Repo->>DB: SELECT * FROM workflows WHERE id = $1
    Repo-->>PEngine: Return db.Workflow
    
    PEngine->>Repo: RestoreWorkflow(ctx, dbWorkflow)
    Repo->>Repo: JSON unmarshal workflow definition
    Repo->>Repo: Reconstruct workflow object
    Repo-->>PEngine: Return interfaces.Workflow
    PEngine-->>Client: (workflow, dbWorkflow, nil)
    
    Note over Client,DB: Continue Execution with New Context
    Client->>PEngine: ExecuteWithPersistence(ctx, workflow, newExecCtx)
    Note over PEngine: Resume from where it left off
    PEngine->>PEngine: Continue dynamic execution path
    PEngine->>Repo: UpdateWorkflowExecution(ctx, id, "completed", startTime, endTime, nil)
    Repo->>DB: UPDATE workflows SET status='completed'
    PEngine-->>Client: (WorkflowResult, db.Workflow, nil)
```

### Error Handling and Retry

```mermaid
sequenceDiagram
    participant Engine
    participant Task
    participant Pool as Worker Pool
    participant Worker
    
    Engine->>Pool: SubmitTask(task)
    Pool->>Worker: Execute task
    Worker->>Task: Execute(context)
    Task-->>Worker: TaskResult (failed)
    Worker-->>Pool: Task failed
    
    alt Retry Available
        Pool->>Pool: Check retry policy
        Pool->>Pool: Wait retry delay
        Pool->>Worker: Retry task execution
        Worker->>Task: Execute(context)
        Task-->>Worker: TaskResult (success)
        Worker-->>Pool: Task completed
        Pool-->>Engine: Success result
    else No Retries Left
        Pool-->>Engine: Failure result
        Engine->>Engine: Handle failure policy
        alt Continue on Failure
            Engine->>Engine: Continue workflow
        else Terminate on Failure
            Engine->>Engine: Terminate workflow
        end
    end
```

## Data Flow

### Workflow Execution Data Flow

```mermaid
flowchart TD
    A[Client Request] --> B[Engine Factory]
    B --> C{Database Configured?}
    C -->|Yes| D[Persistent Engine]
    C -->|No| E[In-Memory Engine]
    
    D --> F[Save to Database]
    E --> G[Memory Storage]
    
    F --> H[Execute Workflow]
    G --> H
    
    H --> I[Task Execution]
    I --> J{Task Result}
    J -->|Success| K[Next Task]
    J -->|Failure| L{Retry Policy}
    L -->|Retry| I
    L -->|Fail| M[Error Handling]
    
    K --> N{More Tasks?}
    N -->|Yes| I
    N -->|No| O[Workflow Complete]
    
    M --> P{Failure Policy}
    P -->|Continue| K
    P -->|Terminate| Q[Workflow Failed]
    
    O --> R[Update Database]
    Q --> R
    R --> S[Return Result]
```

### Database Persistence Flow

```mermaid
flowchart LR
    A[Workflow Definition] --> B[Serialize to JSON]
    B --> C[Save to workflows table]
    C --> D[Execute Workflow]
    D --> E[Update Status]
    E --> F{Execution Complete?}
    F -->|No| G[Update Progress]
    G --> D
    F -->|Yes| H[Final Status Update]
    H --> I[Workflow Record]
    
    J[Retriggering Request] --> K[Load from Database]
    K --> L[Deserialize JSON]
    L --> M[Restore Workflow]
    M --> N[Continue Execution]
    N --> E
```

## Design Patterns

### 1. Factory Pattern

**Location**: `engine/factory.go`

**Purpose**: Creates appropriate workflow engine instances with automatic database detection

```go
type WorkflowEngineFactory struct{}

// Auto-detects database configuration from environment variables
func (f *WorkflowEngineFactory) CreateDefaultEngine() (interfaces.WorkflowEngine, error) {
    if f.isDatabaseConfigured() {
        return f.CreatePersistentEngine()
    }
    return f.CreateInMemoryEngine(), nil
}

// Creates database-backed engine with migrations
func (f *WorkflowEngineFactory) CreatePersistentEngine() (*PersistentWorkflowEngine, error)

// Creates in-memory engine for testing/development
func (f *WorkflowEngineFactory) CreateInMemoryEngine() interfaces.WorkflowEngine

// Checks for required environment variables (DB_HOST, DB_PORT, etc.)
func (f *WorkflowEngineFactory) isDatabaseConfigured() bool

// Creates database config from environment variables
func (f *WorkflowEngineFactory) getDatabaseConfig() *database.Config
```

### 2. Builder Pattern

**Location**: `builder/workflow_builder.go`

**Purpose**: Constructs complex workflow objects step by step

```go
type WorkflowBuilder struct {
    // Builder state
}

func (b *WorkflowBuilder) NewWorkflow(id string) *WorkflowBuilder
func (b *WorkflowBuilder) AddTask(task interfaces.Task) *WorkflowBuilder
func (b *WorkflowBuilder) SetExecutionMode(mode interfaces.ExecutionMode) *WorkflowBuilder
func (b *WorkflowBuilder) Build() (interfaces.Workflow, error)
```

### 3. Repository Pattern

**Location**: `repository/workflow_repository.go`

**Purpose**: Abstracts data access logic for workflow persistence

```go
type WorkflowRepository struct {
    queries *db.Queries
}

func (r *WorkflowRepository) SaveWorkflow(ctx context.Context, workflow interfaces.Workflow) (*db.Workflow, error)
func (r *WorkflowRepository) GetWorkflow(ctx context.Context, id uuid.UUID) (*db.Workflow, error)
func (r *WorkflowRepository) RestoreWorkflow(ctx context.Context, dbWorkflow *db.Workflow) (interfaces.Workflow, error)
```

### 4. Strategy Pattern

**Location**: `engine/workflow_engine.go`

**Purpose**: Different execution strategies for workflow modes with dynamic path following

```go
func (we *WorkflowEngineImpl) Execute(ctx context.Context, workflow interfaces.Workflow, execCtx interfaces.ExecutionContext) *interfaces.WorkflowResult {
    switch workflow.GetExecutionMode() {
    case interfaces.Sequential:
        return we.executeSequential(ctx, workflow, execCtx)
    case interfaces.Parallel:
        return we.executeParallel(ctx, workflow, execCtx)
    case interfaces.Mixed:
        return we.executeMixed(ctx, workflow, execCtx)
    }
}

// Dynamic path execution with retry logic and failure handling
func (we *WorkflowEngineImpl) executeDynamicPath(ctx context.Context, task interfaces.Task, 
    allTasks []interfaces.Task, taskResults map[string]*interfaces.TaskResult, 
    executedTasks map[string]bool, execCtx interfaces.ExecutionContext, startTime time.Time) error

// Finds tasks with no dependencies to start execution
func (we *WorkflowEngineImpl) findStartingTasks(tasks []interfaces.Task) []interfaces.Task
```

### 5. Observer Pattern

**Location**: Throughout the engine for status updates and notifications

**Purpose**: Notify interested parties of workflow state changes

### 6. Command Pattern

**Location**: `core/task.go`

**Purpose**: Encapsulate task execution as objects

```go
type TaskExecutor func(ctx context.Context, execCtx interfaces.ExecutionContext) *interfaces.TaskResult

type BaseTask struct {
    id       string
    executor TaskExecutor
    // other fields
}
```

## Key Architectural Decisions

### 1. Interface-Driven Design
- All core components (`WorkflowEngine`, `Task`, `Workflow`, `ExecutionContext`) are defined as interfaces
- Enables easy testing, mocking, and multiple implementations
- Clean separation between contracts and implementations

### 2. Automatic Database Detection
- Factory pattern with environment variable detection (`DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`)
- Seamless fallback to in-memory engine when database is not configured
- Zero-configuration database setup with automatic migrations

### 3. Layered Architecture
- **Interface Layer**: Contracts and abstractions (`pkg/interfaces`)
- **Core Layer**: Business logic and workflow execution (`pkg/core`, `pkg/engine`)
- **Data Layer**: Database operations and persistence (`pkg/database`, `pkg/repository`)
- **Builder Layer**: Workflow construction and validation (`pkg/builder`)

### 4. Flexible Execution Strategies
- Sequential, Parallel, and Mixed execution modes
- Dynamic path execution with dependency resolution
- Worker pool for concurrent task execution with configurable pool size

### 5. Comprehensive Error Handling
- Retry policies with configurable backoff strategies (Linear, Exponential, Fixed)
- Failure policies (Fail, Continue, Retry) with customizable actions
- Detailed error tracking and workflow state persistence

### 6. Workflow Persistence and Recovery
- Database-backed workflow state management
- Support for workflow retriggering and resumption
- Pending state handling for long-running async operations
- Timeout management with configurable durations

## Performance Considerations

### Worker Pool Optimization
- Configurable worker pool size based on system resources
- Efficient task distribution and load balancing
- Context-based cancellation for resource cleanup

### Database Optimization
- Automatic database migrations with proper indexing
- Connection pooling through database configuration
- Efficient workflow state serialization using JSON
- Optimized queries for workflow retrieval and status updates

### Memory Management
- Efficient task result storage and cleanup
- Resource pooling for concurrent operations
- Proper goroutine lifecycle management
- Context-based timeout handling

### Scalability
- Horizontal scaling through multiple engine instances
- Database-backed state sharing across instances
- Asynchronous workflow execution with persistence
- Support for long-running workflows with retriggering

## Security Considerations

### Database Security
- Environment variable-based configuration (no hardcoded credentials)
- Secure database connections with proper authentication
- Input validation and SQL injection prevention

### Workflow Security
- Context-based execution with proper isolation
- Secure task parameter handling
- Audit trail through workflow state persistence
- Timeout-based resource protection

### Monitoring and Observability
- Comprehensive workflow state tracking
- Error logging and failure analysis
- Performance metrics through execution context
- Database operation monitoring and health checks

This architecture provides a robust, scalable, and maintainable workflow engine capable of handling complex business processes with reliability and performance.