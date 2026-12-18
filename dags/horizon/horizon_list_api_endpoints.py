# dagsmith: v1
'List every REST endpoint offered by YOUR Connection Server (from its swagger)\n\nUse this to verify the endpoint paths and versions used by these scripts against your Horizon version (also at https://<cs>/rest/swagger-ui.html).'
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

_ARGS = ('contains',)
_REQUIRED = ()


@dag(
    dag_id='horizon_list_api_endpoints',
    description='List every REST endpoint offered by YOUR Connection Server (from its swagger)',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'contains': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
    },
)
def horizon_list_api_endpoints():
    @task
    def list_api_endpoints(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('list_api_endpoints', params["conn_id"], **kwargs)

    list_api_endpoints()


horizon_list_api_endpoints()
