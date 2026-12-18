# dagsmith: v1
'Post text to a Slack / Teams / Mattermost incoming webhook\n\nPost text to a Slack / Teams / Mattermost incoming webhook'
from __future__ import annotations

import os
import sys
from datetime import datetime

# Horizon task helper package lives in a zip so Airflow's DAG folder stays
# limited to the workflow files (and DagSmith only lists the workflows).
_HORIZON_LIB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".horizon_lib", "horizon_tasks.zip")
if _HORIZON_LIB not in sys.path:
    sys.path.insert(0, _HORIZON_LIB)

from horizon_tasks._compat import AirflowFailException, Param, dag, task  # noqa: E402
from horizon_tasks.runner import DEFAULT_CONN_ID, run_task  # noqa: E402

_ARGS = ('webhook_url', 'text')
_REQUIRED = ('webhook_url', 'text',)


@dag(
    dag_id='horizon_post_to_webhook',
    description='Post text to a Slack / Teams / Mattermost incoming webhook',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        'webhook_url': Param(None, type=['null', 'string'], description='Required str'),
        'text': Param(None, type=['null', 'string'], description='Required str'),
    },
)
def horizon_post_to_webhook():
    @task
    def post_to_webhook(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('post_to_webhook', **kwargs)

    post_to_webhook()


horizon_post_to_webhook()
