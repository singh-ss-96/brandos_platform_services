import json
from datetime import datetime

from workflow_repository import (
    WorkflowRepository
)


def process_event(event):

    workflow_id = event["workflowId"]

    workflow_name = event["workflowName"]

    status = event["status"]

    WorkflowRepository.save_execution(
        workflow_id=workflow_id,
        workflow_name=workflow_name,
        status=status,
        payload=json.dumps(event),
        created_at=datetime.utcnow()
    )
