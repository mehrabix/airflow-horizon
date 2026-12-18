# dagsmith: v1
'Log off sessions by ID\n\nLog off sessions by ID'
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

_ARGS = ('session_ids', 'forced')
_REQUIRED = ('session_ids',)


@dag(
    dag_id='horizon_logoff_sessions',
    description='Log off sessions by ID',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'session_ids': Param(None, type=['null', 'array'], description='Required list[str]'),
        'forced': Param(False, type=['null', 'boolean'], description='Optional bool (default: False)'),
    },
)
def horizon_logoff_sessions():
    @task
    def logoff_sessions(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('logoff_sessions', params["conn_id"], **kwargs)

    logoff_sessions()


horizon_logoff_sessions()
