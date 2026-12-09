CREATE TABLE workflow_execution (

  workflow_id STRING(64) NOT NULL,

  workflow_name STRING(128),

  status STRING(32),

  payload JSON,

  created_at TIMESTAMP OPTIONS (
      allow_commit_timestamp=true
  )

) PRIMARY KEY(workflow_id);