# dagsmith: v1
'List machines with optional filters\n\nList machines with optional filters'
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

_ARGS = ('pool_name', 'state', 'name_contains', 'user', 'custom_filter', 'max_results')
_REQUIRED = ()


@dag(
    dag_id='horizon_list_machines',
    description='List machines with optional filters',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'pool_name': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'state': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'name_contains': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'user': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'custom_filter': Param(None, type=['null', 'object'], description='Optional Optional[dict] (default: None)'),
        'max_results': Param(5000, type=['null', 'integer'], description='Optional int (default: 5000)'),
    },
)
def horizon_list_machines():
    @task
    def list_machines(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('list_machines', params["conn_id"], **kwargs)

    list_machines()


horizon_list_machines()
