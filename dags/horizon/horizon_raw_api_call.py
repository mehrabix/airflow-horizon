# dagsmith: v1
'Call ANY Horizon REST endpoint (escape hatch)\n\npath is relative to /rest, e.g. /inventory/v1/machines. Use list_api_endpoints to discover paths.'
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

_ARGS = ('method', 'path', 'params', 'body')
_REQUIRED = ()


@dag(
    dag_id='horizon_raw_api_call',
    description='Call ANY Horizon REST endpoint (escape hatch)',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'method': Param('GET', type=['null', 'string'], description="Optional str (default: 'GET')"),
        'path': Param('/inventory/v1/desktop-pools', type=['null', 'string'], description="Optional str (default: '/inventory/v1/desktop-pools')"),
        'params': Param(None, type=['null', 'object'], description='Optional Optional[dict] (default: None)'),
        'body': Param(None, type=['null', 'object'], description='Optional Optional[dict] (default: None)'),
    },
)
def horizon_raw_api_call():
    @task
    def raw_api_call(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('raw_api_call', params["conn_id"], **kwargs)

    raw_api_call()


horizon_raw_api_call()
