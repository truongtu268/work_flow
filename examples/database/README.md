# Database Workflow Persistence Example

This example demonstrates how to use the workflow engine with database persistence capabilities.

## Overview

The example shows:
- Setting up database connection and migrations
- Creating a persistent workflow engine
- Executing workflows with database persistence
- Listing and managing persisted workflows
- Restoring workflows from the database

## Prerequisites

1. **PostgreSQL Database**: You need a running PostgreSQL instance
2. **Environment Variables**: Set the following environment variables:
   ```bash
   export DB_HOST=localhost
   export DB_PORT=5432
   export DB_USER=your_username
   export DB_PASSWORD=your_password
   export DB_NAME=workflow_db
   export DB_SSLMODE=disable
   ```

## Running the Example

1. **Start PostgreSQL** (if not already running):
   ```bash
   # Using Homebrew on macOS
   brew services start postgresql
   
   # Or using Docker
   docker run --name postgres -e POSTGRES_PASSWORD=password -p 5432:5432 -d postgres
   ```

2. **Create the database**:
   ```sql
   CREATE DATABASE workflow_db;
   ```

3. **Set environment variables**:
   ```bash
   export DB_HOST=localhost
   export DB_PORT=5432
   export DB_USER=postgres
   export DB_PASSWORD=password
   export DB_NAME=workflow_db
   export DB_SSLMODE=disable
   ```

4. **Run the example**:
   ```bash
   cd examples/database
   go run database_example.go
   ```

## What the Example Does

### 1. Database Setup
- Connects to PostgreSQL using environment variables
- Runs database migrations to create the workflow tables
- Sets up connection pooling and health checks

### 2. Workflow Definition
The example creates a data processing workflow with three tasks:
- **DataProcessingTask**: Simulates processing a CSV file
- **ValidationTask**: Validates the processed data
- **NotificationTask**: Sends a completion notification

### 3. Workflow Execution
- **Synchronous Execution**: Executes the workflow and waits for completion
- **Asynchronous Execution**: Starts the workflow and continues with other operations
- **Database Persistence**: All workflow states are saved to the database

### 4. Workflow Management
- **List Workflows**: Shows all workflows stored in the database
- **Filter by Status**: Lists workflows by their execution status
- **Workflow Restoration**: Demonstrates loading workflows from the database

## Database Schema

The example uses the following database tables:

### workflows
- `id`: Unique workflow identifier
- `name`: Workflow name
- `status`: Current execution status
- `execution_mode`: Sequential, Parallel, or Mixed
- `created_at`: Creation timestamp
- `updated_at`: Last update timestamp
- `started_at`: Execution start time
- `completed_at`: Execution completion time
- `error_message`: Error details (if failed)

### tasks
- `id`: Unique task identifier
- `workflow_id`: Reference to parent workflow
- `name`: Task name
- `status`: Current task status
- `dependencies`: JSON array of task dependencies
- `max_retries`: Maximum retry attempts
- `created_at`: Creation timestamp
- `updated_at`: Last update timestamp
- `started_at`: Execution start time
- `completed_at`: Execution completion time
- `error_message`: Error details (if failed)

## Key Features Demonstrated

1. **Persistent Workflow Engine**: Extends the base workflow engine with database persistence
2. **Automatic State Management**: Workflow and task states are automatically saved
3. **Error Handling**: Failed workflows and tasks are properly recorded
4. **Workflow Recovery**: Ability to restore and resume workflows from the database
5. **Connection Management**: Robust database connection handling with pooling
6. **Migration Support**: Automatic database schema setup and versioning

## Configuration Options

The database manager supports various configuration options:

```go
config := &database.Config{
    Host:            "localhost",
    Port:            5432,
    User:            "postgres",
    Password:        "password",
    DBName:          "workflow_db",
    SSLMode:         "disable",
    MaxOpenConns:    25,
    MaxIdleConns:    5,
    ConnMaxLifetime: 30 * time.Minute,
    ConnMaxIdleTime: 5 * time.Minute,
}
```

## Error Handling

The example includes comprehensive error handling for:
- Database connection failures
- Migration errors
- Workflow execution failures
- Task validation errors
- Transaction rollbacks

## Performance Considerations

- **Connection Pooling**: Configured for optimal database performance
- **Batch Operations**: Efficient handling of multiple workflows
- **Indexing**: Database tables are properly indexed for fast queries
- **Prepared Statements**: Uses sqlc for type-safe, efficient queries

## Extending the Example

You can extend this example by:
1. Adding more complex task types
2. Implementing custom retry policies
3. Adding workflow scheduling capabilities
4. Integrating with external systems
5. Adding monitoring and metrics collection