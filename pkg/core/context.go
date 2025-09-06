package core

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"
	"workflow/pkg/interfaces"
)

// ExecutionContextImpl implements the ExecutionContext interface
type ExecutionContextImpl struct {
	ctx      context.Context
	data     map[string]interface{}
	services map[reflect.Type]interface{}
	metadata map[string]interface{}
	mu       sync.RWMutex
}

// NewExecutionContext creates a new execution context
func NewExecutionContext(ctx context.Context) *ExecutionContextImpl {
	if ctx == nil {
		ctx = context.Background()
	}
	
	return &ExecutionContextImpl{
		ctx:      ctx,
		data:     make(map[string]interface{}),
		services: make(map[reflect.Type]interface{}),
		metadata: map[string]interface{}{
			"created_at": time.Now(),
			"version":    "1.0.0",
		},
	}
}

// GetData retrieves data from context by key
func (ec *ExecutionContextImpl) GetData(key string) (interface{}, bool) {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	
	value, exists := ec.data[key]
	return value, exists
}

// SetData stores data in context
func (ec *ExecutionContextImpl) SetData(key string, value interface{}) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	
	ec.data[key] = value
}

// HasData checks if context contains data for key
func (ec *ExecutionContextImpl) HasData(key string) bool {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	
	_, exists := ec.data[key]
	return exists
}

// GetService retrieves service instance by type (dependency injection)
func (ec *ExecutionContextImpl) GetService(serviceType reflect.Type) (interface{}, error) {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	
	service, exists := ec.services[serviceType]
	if !exists {
		return nil, fmt.Errorf("service of type %s not registered", serviceType.String())
	}
	
	return service, nil
}

// RegisterService registers service instance
func (ec *ExecutionContextImpl) RegisterService(serviceType reflect.Type, instance interface{}) error {
	if serviceType == nil {
		return errors.New("service type cannot be nil")
	}
	
	if instance == nil {
		return errors.New("service instance cannot be nil")
	}
	
	// Validate that instance implements the service type
	instanceType := reflect.TypeOf(instance)
	if !instanceType.Implements(serviceType) && !instanceType.AssignableTo(serviceType) {
		return fmt.Errorf("instance of type %s does not implement service type %s", instanceType.String(), serviceType.String())
	}
	
	ec.mu.Lock()
	defer ec.mu.Unlock()
	
	ec.services[serviceType] = instance
	return nil
}

// GetMetadata returns execution metadata
func (ec *ExecutionContextImpl) GetMetadata() map[string]interface{} {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	
	// Return a copy to prevent external modification
	metadata := make(map[string]interface{})
	for k, v := range ec.metadata {
		metadata[k] = v
	}
	
	return metadata
}

// CreateChildContext creates child context for parallel execution
func (ec *ExecutionContextImpl) CreateChildContext() interfaces.ExecutionContext {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	
	child := NewExecutionContext(ec.ctx)
	
	// Copy data to child context
	for k, v := range ec.data {
		child.data[k] = v
	}
	
	// Copy services to child context
	for k, v := range ec.services {
		child.services[k] = v
	}
	
	// Copy metadata to child context
	for k, v := range ec.metadata {
		child.metadata[k] = v
	}
	
	// Add child-specific metadata
	child.metadata["parent_context"] = true
	child.metadata["child_created_at"] = time.Now()
	
	return child
}

// GetContext returns the underlying Go context
func (ec *ExecutionContextImpl) GetContext() context.Context {
	return ec.ctx
}

// WithCancel returns a copy with cancellation capability
func (ec *ExecutionContextImpl) WithCancel() (interfaces.ExecutionContext, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ec.ctx)
	newExecCtx := ec.copyWithContext(ctx)
	return newExecCtx, cancel
}

// WithTimeout returns a copy with timeout
func (ec *ExecutionContextImpl) WithTimeout(timeout time.Duration) (interfaces.ExecutionContext, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ec.ctx, timeout)
	newExecCtx := ec.copyWithContext(ctx)
	return newExecCtx, cancel
}

// copyWithContext creates a copy of the execution context with a new Go context
func (ec *ExecutionContextImpl) copyWithContext(ctx context.Context) *ExecutionContextImpl {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	
	newExecCtx := NewExecutionContext(ctx)
	
	// Copy data
	for k, v := range ec.data {
		newExecCtx.data[k] = v
	}
	
	// Copy services
	for k, v := range ec.services {
		newExecCtx.services[k] = v
	}
	
	// Copy metadata
	for k, v := range ec.metadata {
		newExecCtx.metadata[k] = v
	}
	
	return newExecCtx
}

// SetMetadata sets a metadata value
func (ec *ExecutionContextImpl) SetMetadata(key string, value interface{}) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	
	ec.metadata[key] = value
}

// GetDataKeys returns all data keys
func (ec *ExecutionContextImpl) GetDataKeys() []string {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	
	keys := make([]string, 0, len(ec.data))
	for k := range ec.data {
		keys = append(keys, k)
	}
	
	return keys
}

// ConcurrentExecutionContextImpl extends ExecutionContextImpl with concurrency support
type ConcurrentExecutionContextImpl struct {
	*ExecutionContextImpl
	concurrentMu sync.RWMutex
}

// NewConcurrentExecutionContext creates a new concurrent execution context
func NewConcurrentExecutionContext(ctx context.Context) *ConcurrentExecutionContextImpl {
	return &ConcurrentExecutionContextImpl{
		ExecutionContextImpl: NewExecutionContext(ctx),
	}
}

// GetMutex returns mutex for thread-safe operations
func (cec *ConcurrentExecutionContextImpl) GetMutex() *sync.RWMutex {
	return &cec.concurrentMu
}

// Lock acquires write lock
func (cec *ConcurrentExecutionContextImpl) Lock() {
	cec.concurrentMu.Lock()
}

// Unlock releases write lock
func (cec *ConcurrentExecutionContextImpl) Unlock() {
	cec.concurrentMu.Unlock()
}

// RLock acquires read lock
func (cec *ConcurrentExecutionContextImpl) RLock() {
	cec.concurrentMu.RLock()
}

// RUnlock releases read lock
func (cec *ConcurrentExecutionContextImpl) RUnlock() {
	cec.concurrentMu.RUnlock()
}

// ContextFactoryImpl implements the ContextFactory interface
type ContextFactoryImpl struct{}

// NewContextFactory creates a new context factory
func NewContextFactory() *ContextFactoryImpl {
	return &ContextFactoryImpl{}
}

// CreateContext creates new execution context
func (cf *ContextFactoryImpl) CreateContext(ctx context.Context, initialData map[string]interface{}) interfaces.ExecutionContext {
	execCtx := NewExecutionContext(ctx)
	
	// Set initial data if provided
	if initialData != nil {
		for k, v := range initialData {
			execCtx.SetData(k, v)
		}
	}
	
	return execCtx
}