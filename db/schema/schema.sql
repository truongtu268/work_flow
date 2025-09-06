CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE workflows (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    workflow_data JSONB NOT NULL,
    execution_mode VARCHAR(20) NOT NULL DEFAULT 'sequential',
    timeout_seconds INTEGER NOT NULL DEFAULT 600,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    error_message TEXT
);

CREATE INDEX idx_workflows_status ON workflows(status);
CREATE INDEX idx_workflows_created_at ON workflows(created_at);
CREATE INDEX idx_workflows_name ON workflows(name);
CREATE INDEX idx_workflow_data_gin ON workflows USING GIN (workflow_data);