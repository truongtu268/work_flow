# Environment Setup Guide

## Automatic Database Detection

The workflow engine now supports automatic database detection through environment variables. When you create a workflow engine using the `WorkflowEngineFactory`, it will automatically:

1. **Check for database environment variables**
2. **Use database persistence if configured**
3. **Fall back to in-memory engine if not configured**

## Required Environment Variables

To enable automatic database persistence, set these environment variables:

```bash
export DB_HOST="localhost"          # Database host
export DB_PORT="5432"               # Database port
export DB_USER="postgres"           # Database username
export DB_PASSWORD="your_password"   # Database password
export DB_NAME="workflow_db"         # Database name
```

## Optional Environment Variables

```bash
export DB_SSLMODE="disable"          # SSL mode (default: disable)
```

## Usage Examples

### Basic Usage with Auto-Detection

```go
package main

import (
    "context"
    "log"
    "workflow/pkg/engine"
)

func main() {
    // Create factory
    factory := engine.NewWorkflowEngineFactory()
    
    // Create engine (automatically detects database config)
    workflowEngine, err := factory.CreateDefaultEngine()
    if err != nil {
        log.Fatalf("Failed to create workflow engine: %v", err)
    }
    
    // Engine will be:
    // - Database-backed if env vars are set
    // - In-memory if env vars are not set
}
```

### Force In-Memory Engine

```go
// Always use in-memory engine regardless of env vars
engine := factory.CreateInMemoryEngine()
```

### Force Database Engine

```go
// Always use database engine (will fail if env vars not set)
engine, err := factory.CreatePersistentEngine()
if err != nil {
    log.Fatalf("Database engine creation failed: %v", err)
}
```

## Docker Compose Setup

For development, you can use the provided `docker-compose.yml`:

```bash
# Start PostgreSQL database
docker-compose up -d

# Set environment variables
export DB_HOST="localhost"
export DB_PORT="5433"
export DB_USER="postgres"
export DB_PASSWORD="password"
export DB_NAME="workflow_db"

# Run your application
go run main.go
```

## Environment Variable Detection Logic

The factory uses the following logic:

1. **Check Required Variables**: All of `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME` must be set
2. **Create Database Engine**: If all variables are present, create a persistent engine
3. **Fallback to In-Memory**: If any variable is missing, use in-memory engine
4. **Auto-Migration**: Database engines automatically run migrations on startup
5. **Worker Pool**: Both engines automatically start their worker pools

## Benefits

- **Zero Configuration**: Works out of the box without database setup
- **Environment Aware**: Automatically adapts to deployment environment
- **Development Friendly**: Easy to switch between in-memory and persistent modes
- **Production Ready**: Robust database persistence when configured
- **Backward Compatible**: Existing code continues to work unchanged

## Migration Path

Existing applications can benefit from this feature by simply:

1. **Replace engine creation** with factory usage:
   ```go
   // Old way
   engine := engine.NewWorkflowEngine(workerPool, validator, contextFactory)
   
   // New way
   factory := engine.NewWorkflowEngineFactory()
   engine, err := factory.CreateDefaultEngine()
   ```

2. **Set environment variables** for database persistence (optional)

3. **Remove manual worker pool management** (factory handles this automatically)

The factory ensures that your workflow engine is properly configured and ready to use, regardless of the underlying persistence mechanism.