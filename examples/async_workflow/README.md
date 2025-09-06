# Async Workflow Example

This example demonstrates advanced asynchronous workflow patterns with database persistence, pending states, retriggering, and timeout-based cancellation.

## Features Demonstrated

### 1. Database Persistence
- Workflows are automatically persisted to database
- State is maintained across application restarts
- Full workflow lifecycle tracking

### 2. Pending States
- Workflows can enter pending states waiting for external results
- Graceful handling of asynchronous operations
- State preservation during waiting periods

### 3. Workflow Retriggering
- Resume workflows from database after receiving async results
- Continue execution from the exact point where it was paused
- Maintain context and data across retriggering

### 4. Timeout Management
- Automatic workflow cancellation after specified timeout
- Configurable timeout periods (30 minutes by default)
- Proper cleanup and notification on timeout

## Example Scenarios

### Scenario 1: Basic Async Workflow
```go
// Simple async workflow with pending state
runAsyncWorkflowExample(ctx, workflowEngine, contextFactory)
```

### Scenario 2: Timeout Cancellation
```go
// Demonstrates timeout-based workflow cancellation
runTimeoutCancellationExample(ctx, workflowEngine, contextFactory)
```

### Scenario 3: Advanced Persistent Workflow
```go
// Complete lifecycle with database persistence and retriggering
PersistentAsyncExample()
```

## Workflow Structure

### Order Processing Workflow
1. **Initialize Order** - Set up order processing
2. **Validate Order** - Validate order details
3. **Trigger Payment** - Initiate payment processing
4. **Wait for Payment** - Enter pending state for payment confirmation
5. **Fulfill Order** - Complete order fulfillment

### Key Features
- **Pending State**: Workflow pauses at payment confirmation step
- **Database Persistence**: All state saved to database
- **Retriggering**: Can resume with payment results
- **Timeout Protection**: Automatic cancellation after 30 minutes

## Running the Example

### Prerequisites
1. **Database Setup** (Optional - will use in-memory if not configured):
   ```bash
   export DB_HOST=localhost
   export DB_PORT=5433
   export DB_USER=postgres
   export DB_PASSWORD=password
   export DB_NAME=workflow_db
   ```

2. **Run the Example**:
   ```bash
   cd examples/async_workflow
   go run *.go
   ```

### Expected Output
```
=== Async Workflow with Database Persistence Example ===
This example demonstrates:
- Workflow with database persistence
- Pending state waiting for async results
- Retriggering workflow when results arrive
- Automatic timeout and cancellation after 30 minutes

--- Scenario 1: Workflow with Pending State ---
🚀 Starting async workflow...
📋 Initializing order processing...
✅ Validating order details...
💳 Triggering payment processing...
⏸️ Waiting for payment confirmation...
❓ Payment confirmation not yet received
   - Workflow entering pending state

--- Scenario 2: Workflow Timeout and Cancellation ---
⏰ Starting workflow with timeout monitoring...
❌ Workflow timeout detected!
   - Initiating cancellation procedures

--- Scenario 3: Advanced Persistent Async Workflow ---
🚀 Starting workflow with database persistence...
✅ Workflow started and persisted to database
📡 Simulating external async operation...
🔄 Retriggering workflow from database...
✅ Payment confirmation received
📦 Fulfilling order...
🏁 Workflow completed!
```

## Real-World Use Cases

### E-commerce Order Processing
- Order validation and inventory check
- Payment processing with external gateway
- Fulfillment and shipping coordination
- Customer notification and tracking

### Document Processing Pipeline
- Document upload and validation
- External OCR or AI processing
- Review and approval workflows
- Final document storage and indexing

### Financial Transaction Processing
- Transaction validation and fraud detection
- External bank or payment processor integration
- Compliance checks and reporting
- Settlement and reconciliation

### IoT Device Management
- Device registration and provisioning
- Firmware update coordination
- Health monitoring and alerting
- Maintenance scheduling and execution

## Key Implementation Details

### Database Schema
The workflow engine automatically creates and manages:
- `workflows` table for workflow metadata
- State tracking with status, timestamps, and error handling
- JSON storage for workflow data and execution context

### Error Handling
- Comprehensive error handling at each step
- Automatic retry mechanisms with configurable policies
- Graceful degradation and cleanup procedures
- Detailed logging and monitoring capabilities

### Performance Considerations
- Efficient database queries with proper indexing
- Minimal memory footprint during pending states
- Optimized serialization for workflow data
- Connection pooling and resource management

## Configuration Options

### Environment Variables
```bash
# Database Configuration (optional)
DB_HOST=localhost
DB_PORT=5433
DB_USER=postgres
DB_PASSWORD=password
DB_NAME=workflow_db

# Workflow Configuration
WORKFLOW_TIMEOUT_MINUTES=30
WORKFLOW_RETRY_ATTEMPTS=3
WORKFLOW_RETRY_DELAY_SECONDS=5
```

### Programmatic Configuration
```go
// Custom timeout configuration
execCtx.SetData("timeout_minutes", 45)

// Custom retry policy
execCtx.SetData("max_retries", 5)
execCtx.SetData("retry_delay", "10s")

// Custom notification settings
execCtx.SetData("notification_email", "admin@example.com")
execCtx.SetData("webhook_url", "https://api.example.com/webhook")
```

## Monitoring and Observability

### Workflow Status Tracking
- Real-time status updates in database
- Execution time and performance metrics
- Error tracking and failure analysis
- Audit trail for compliance requirements

### Integration Points
- Webhook notifications for status changes
- Metrics export for monitoring systems
- Log aggregation and analysis
- Health check endpoints for load balancers

## Best Practices

1. **Idempotency**: Ensure all workflow steps are idempotent
2. **Timeouts**: Set appropriate timeouts for external operations
3. **Error Handling**: Implement comprehensive error handling and recovery
4. **Monitoring**: Add proper logging and monitoring at each step
5. **Testing**: Test timeout scenarios and edge cases thoroughly
6. **Documentation**: Document expected behavior and failure modes

## Troubleshooting

### Common Issues

1. **Database Connection Errors**
   - Verify database credentials and connectivity
   - Check firewall and network configuration
   - Ensure database schema is properly migrated

2. **Workflow Timeout Issues**
   - Review timeout configuration values
   - Check external service response times
   - Monitor system resource utilization

3. **Retriggering Failures**
   - Verify workflow exists in database
   - Check workflow status and state
   - Ensure proper context data is provided

### Debug Mode
Enable debug logging for detailed troubleshooting:
```bash
export LOG_LEVEL=debug
go run *.go
```

This will provide detailed information about workflow execution, database operations, and error conditions.