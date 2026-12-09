CREATE TABLE IF NOT EXISTS `PROJECT_ID.DATASET_ID.workflow_execution_registry` (
  execution_id STRING NOT NULL,
  pubsub_message_id STRING NOT NULL,
  event_id STRING NOT NULL,
  workflow_id STRING NOT NULL,
  status STRING NOT NULL,
  input_payload JSON NOT NULL,
  output_payload JSON,
  error_message STRING,
  started_at TIMESTAMP NOT NULL,
  completed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS `PROJECT_ID.DATASET_ID.task_execution_registry` (
  task_execution_id STRING NOT NULL,
  execution_id STRING NOT NULL,
  task_id STRING NOT NULL,
  status STRING NOT NULL,
  input_payload JSON NOT NULL,
  output_payload JSON,
  error_message STRING,
  started_at TIMESTAMP NOT NULL,
  completed_at TIMESTAMP
);
