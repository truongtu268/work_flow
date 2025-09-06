package engine

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"time"

	"workflow/pkg/core"
	"workflow/pkg/database"
	"workflow/pkg/interfaces"
)

// SimpleTaskValidator implements TaskValidator interface
type SimpleTaskValidator struct{}

func (v *SimpleTaskValidator) Validate(task interfaces.Task, execCtx interfaces.ExecutionContext) error {
	return nil // Simple validation - always passes
}

// WorkflowEngineFactory provides methods to create workflow engines
type WorkflowEngineFactory struct{}

// NewWorkflowEngineFactory creates a new factory instance
func NewWorkflowEngineFactory() *WorkflowEngineFactory {
	return &WorkflowEngineFactory{}
}

// CreateDefaultEngine creates a workflow engine with automatic database detection
// If database environment variables are set, it returns a persistent engine
// Otherwise, it returns an in-memory engine
func (f *WorkflowEngineFactory) CreateDefaultEngine() (interfaces.WorkflowEngine, error) {
	// Check if database configuration is available
	if f.isDatabaseConfigured() {
		return f.CreatePersistentEngine()
	}
	return f.CreateInMemoryEngine(), nil
}

// CreatePersistentEngine creates a workflow engine with database persistence
func (f *WorkflowEngineFactory) CreatePersistentEngine() (*PersistentWorkflowEngine, error) {
	// Get database configuration from environment
	config := f.getDatabaseConfig()
	
	// Create database manager
	dbManager := database.NewManager(config)
	
	// Connect to database
	ctx := context.Background()
	if err := dbManager.WaitForConnection(ctx, 5, 2*time.Second); err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	
	// Run migrations
	if err := dbManager.RunMigrations("../../migrations"); err != nil {
		return nil, fmt.Errorf("failed to run migrations: %w", err)
	}
	
	// Get database connection
	db := dbManager.GetDB()
	
	// Create worker pool
	workerPool := NewWorkerPool(&WorkerPoolConfig{
		WorkerCount:   10,
		QueueSize:     100,
		TaskTimeout:   30 * time.Second,
		ShutdownDelay: 5 * time.Second,
	})
	
	// Create task validator (simple implementation)
	validator := &SimpleTaskValidator{}
	
	// Create context factory
	contextFactory := core.NewContextFactory()
	
	// Create persistent engine
	engine := NewPersistentWorkflowEngine(db, workerPool, validator, contextFactory)

	// Start the worker pool
	workerPool.Start(ctx)

	return engine, nil
}

// CreateInMemoryEngine creates a workflow engine without database persistence
func (f *WorkflowEngineFactory) CreateInMemoryEngine() interfaces.WorkflowEngine {
	// Create worker pool
	workerPool := NewWorkerPool(&WorkerPoolConfig{
		WorkerCount:   10,
		QueueSize:     100,
		TaskTimeout:   30 * time.Second,
		ShutdownDelay: 5 * time.Second,
	})
	
	// Create task validator (simple implementation)
	validator := &SimpleTaskValidator{}
	
	// Create context factory
	contextFactory := core.NewContextFactory()
	
	// Create in-memory engine
	engine := NewWorkflowEngine(workerPool, validator, contextFactory)

	// Start the worker pool
	ctx := context.Background()
	workerPool.Start(ctx)

	return engine
}

// isDatabaseConfigured checks if database environment variables are set
func (f *WorkflowEngineFactory) isDatabaseConfigured() bool {
	requiredVars := []string{"DB_HOST", "DB_PORT", "DB_USER", "DB_PASSWORD", "DB_NAME"}
	
	for _, varName := range requiredVars {
		if os.Getenv(varName) == "" {
			return false
		}
	}
	
	return true
}

// getDatabaseConfig creates database configuration from environment variables
func (f *WorkflowEngineFactory) getDatabaseConfig() *database.Config {
	port, _ := strconv.Atoi(getEnvOrDefault("DB_PORT", "5432"))
	
	return &database.Config{
		Host:     getEnvOrDefault("DB_HOST", "localhost"),
		Port:     port,
		User:     getEnvOrDefault("DB_USER", "postgres"),
		Password: getEnvOrDefault("DB_PASSWORD", ""),
		DBName:   getEnvOrDefault("DB_NAME", "workflow_db"),
		SSLMode:  getEnvOrDefault("DB_SSLMODE", "disable"),
	}
}

// getEnvOrDefault returns environment variable value or default if not set
func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// CreateDefaultEngineWithConfig creates a workflow engine with explicit database config
func (f *WorkflowEngineFactory) CreateDefaultEngineWithConfig(dbConfig *database.Config) (interfaces.WorkflowEngine, error) {
	if dbConfig == nil {
		return f.CreateInMemoryEngine(), nil
	}
	
	// Create database manager
	dbManager := database.NewManager(dbConfig)
	
	// Connect to database
	ctx := context.Background()
	if err := dbManager.WaitForConnection(ctx, 5, 2*time.Second); err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	
	// Run migrations
	if err := dbManager.RunMigrations("../../migrations"); err != nil {
		return nil, fmt.Errorf("failed to run migrations: %w", err)
	}
	
	// Get database connection
	db := dbManager.GetDB()
	
	// Create worker pool
	workerPool := NewWorkerPool(&WorkerPoolConfig{
		WorkerCount:   10,
		QueueSize:     100,
		TaskTimeout:   30 * time.Second,
		ShutdownDelay: 5 * time.Second,
	})
	
	// Create task validator (simple implementation)
	validator := &SimpleTaskValidator{}
	
	// Create context factory
	contextFactory := core.NewContextFactory()
	
	// Create persistent engine
	engine := NewPersistentWorkflowEngine(db, workerPool, validator, contextFactory)
	
	return engine, nil
}