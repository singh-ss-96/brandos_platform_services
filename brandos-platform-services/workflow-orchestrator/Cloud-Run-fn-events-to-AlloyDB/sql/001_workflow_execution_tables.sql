CREATE TABLE IF NOT EXISTS public.workflow_execution_registry (
    execution_id UUID PRIMARY KEY,
    pubsub_message_id VARCHAR(255) NOT NULL,
    event_id UUID NOT NULL REFERENCES public.event_registry(event_id),
    workflow_id UUID NOT NULL REFERENCES public.workflow_registry(workflow_id),
    status VARCHAR(16) NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    input_payload JSONB NOT NULL,
    output_payload JSONB,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    UNIQUE (pubsub_message_id, workflow_id)
);

CREATE TABLE IF NOT EXISTS public.task_execution_registry (
    task_execution_id UUID PRIMARY KEY,
    execution_id UUID NOT NULL REFERENCES public.workflow_execution_registry(execution_id),
    task_id UUID NOT NULL REFERENCES public.task_registry(task_id),
    status VARCHAR(16) NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    input_payload JSONB NOT NULL,
    output_payload JSONB,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    UNIQUE (execution_id, task_id)
);

CREATE INDEX IF NOT EXISTS workflow_execution_status_idx
    ON public.workflow_execution_registry (status, started_at);
