-- name: CreateWorkflow :one
INSERT INTO workflows (
    name, status, workflow_data, execution_mode, timeout_seconds
) VALUES (
    $1, $2, $3, $4, $5
) RETURNING *;

-- name: GetWorkflow :one
SELECT * FROM workflows WHERE id = $1;

-- name: GetWorkflowByName :one
SELECT * FROM workflows WHERE name = $1;

-- name: ListWorkflows :many
SELECT * FROM workflows
ORDER BY created_at DESC
LIMIT $1 OFFSET $2;

-- name: ListWorkflowsByStatus :many
SELECT * FROM workflows
WHERE status = $1
ORDER BY created_at DESC
LIMIT $2 OFFSET $3;

-- name: UpdateWorkflowStatus :one
UPDATE workflows
SET status = $2, updated_at = NOW()
WHERE id = $1
RETURNING *;

-- name: UpdateWorkflowData :one
UPDATE workflows
SET workflow_data = $2, updated_at = NOW()
WHERE id = $1
RETURNING *;

-- name: UpdateWorkflowExecution :one
UPDATE workflows
SET 
    status = $2,
    started_at = $3,
    completed_at = $4,
    error_message = $5,
    updated_at = NOW()
WHERE id = $1
RETURNING *;

-- name: DeleteWorkflow :exec
DELETE FROM workflows WHERE id = $1;

-- name: CountWorkflows :one
SELECT COUNT(*) FROM workflows;

-- name: CountWorkflowsByStatus :one
SELECT COUNT(*) FROM workflows WHERE status = $1;