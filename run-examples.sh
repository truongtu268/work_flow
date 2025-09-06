#!/bin/bash

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

# Set database environment variables
export DB_HOST=localhost
export DB_PORT=5433
export DB_USER=postgres
export DB_PASSWORD=password
export DB_NAME=workflow_db
export DB_SSLMODE=disable

print_status "Starting PostgreSQL with Docker Compose..."
docker-compose up -d postgres

if [ $? -ne 0 ]; then
    print_error "Failed to start PostgreSQL container"
    exit 1
fi

print_status "Waiting for PostgreSQL to be ready..."
for i in {1..30}; do
    if docker-compose exec -T postgres pg_isready -U postgres -d workflow_db > /dev/null 2>&1; then
        print_success "PostgreSQL is ready!"
        break
    fi
    if [ $i -eq 30 ]; then
        print_error "PostgreSQL failed to start within 30 seconds"
        exit 1
    fi
    sleep 1
done

# Build the project
print_status "Building the project..."
go mod tidy
go build ./...

if [ $? -ne 0 ]; then
    print_error "Failed to build the project"
    exit 1
fi

print_success "Project built successfully!"

# Function to run an example
run_example() {
    local example_path=$1
    local example_name=$2
    
    print_status "Running $example_name example..."
    echo "==========================================="
    
    cd "$example_path" || {
        print_error "Failed to change directory to $example_path"
        return 1
    }
    
    go run *.go
    local exit_code=$?
    
    cd - > /dev/null || exit 1
    
    if [ $exit_code -eq 0 ]; then
        print_success "$example_name example completed successfully!"
    else
        print_error "$example_name example failed with exit code $exit_code"
        return 1
    fi
    
    echo ""
}

# Run all examples
print_status "Running all workflow examples..."
echo ""

# Basic timeout example
run_example "examples/timeout" "Timeout"

# Advanced workflow example
run_example "examples/advance" "Advanced Workflow"

# Dynamic workflow example
run_example "examples/dynamic" "Dynamic Workflow"

# Database persistence example
run_example "examples/database" "Database Persistence"

print_success "All examples have been executed!"

# Optional: Show database contents
print_status "Checking database contents..."
docker-compose exec -T postgres psql -U postgres -d workflow_db -c "\\dt" 2>/dev/null
if [ $? -eq 0 ]; then
    echo ""
    print_status "Workflows in database:"
    docker-compose exec -T postgres psql -U postgres -d workflow_db -c "SELECT id, name, status, created_at FROM workflows ORDER BY created_at DESC LIMIT 10;" 2>/dev/null
fi

print_status "To stop PostgreSQL: docker-compose down"
print_status "To view logs: docker-compose logs postgres"
print_status "To access pgAdmin: http://localhost:8080 (admin@workflow.com / admin)"