INSERT INTO workflow_execution (
    workflow_id,
    workflow_name,
    status,
    payload,
    created_at
)
VALUES (
    'WF001',
    'BrandOS-Initial-Test',
    'STARTED',
    JSON '{"source":"seed"}',
    PENDING_COMMIT_TIMESTAMP()
);