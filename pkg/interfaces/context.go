package interfaces

import (
	"context"
	"reflect"
	"sync"
	"time"
)

// ExecutionContext interface for execution context management
// Follows Dependency Inversion Principle - high-level modules depend on abstractions
type ExecutionContext interface {
	// GetData retrieves data from context by key
	GetData(key string) (interface{}, bool)
	
	// SetData stores data in context
	SetData(key string, value interface{})
	
	// HasData checks if context contains data for key
	HasData(key string) bool
	
	// GetService retrieves service instance by type (dependency injection)
	GetService(serviceType reflect.Type) (interface{}, error)
	
	// RegisterService registers service instance
	RegisterService(serviceType reflect.Type, instance interface{}) error
	
	// GetMetadata returns execution metadata (timestamps, user info, etc.)
	GetMetadata() map[string]interface{}
	
	// CreateChildContext creates child context for parallel execution
	CreateChildContext() ExecutionContext
	
	// GetContext returns the underlying Go context
	GetContext() context.Context
	
	// WithCancel returns a copy with cancellation capability
	WithCancel() (ExecutionContext, context.CancelFunc)
	
	// WithTimeout returns a copy with timeout
	WithTimeout(timeout time.Duration) (ExecutionContext, context.CancelFunc)
}

// ContextFactory interface for creating execution contexts
// Follows Factory Pattern and Open/Closed Principle
type ContextFactory interface {
	// CreateContext creates new execution context
	CreateContext(ctx context.Context, initialData map[string]interface{}) ExecutionContext
}

// ServiceRegistry interface for dependency injection
type ServiceRegistry interface {
	// Register registers a service instance
	Register(serviceType reflect.Type, instance interface{}) error
	
	// Resolve resolves a service instance by type
	Resolve(serviceType reflect.Type) (interface{}, error)
	
	// RegisterSingleton registers a singleton service
	RegisterSingleton(serviceType reflect.Type, factory func() interface{}) error
}

// ConcurrentExecutionContext extends ExecutionContext with concurrency support
type ConcurrentExecutionContext interface {
	ExecutionContext
	
	// GetMutex returns mutex for thread-safe operations
	GetMutex() *sync.RWMutex
	
	// Lock acquires write lock
	Lock()
	
	// Unlock releases write lock
	Unlock()
	
	// RLock acquires read lock
	RLock()
	
	// RUnlock releases read lock
	RUnlock()
}