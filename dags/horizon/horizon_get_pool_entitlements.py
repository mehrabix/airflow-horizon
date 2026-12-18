# dagsmith: v1
'Show who is entitled to a desktop pool\n\nShow who is entitled to a desktop pool'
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

_ARGS = ('pool_name', 'resolve_names')
_REQUIRED = ('pool_name',)


@dag(
    dag_id='horizon_get_pool_entitlements',
    description='Show who is entitled to a desktop pool',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'pool_name': Param(None, type=['null', 'string'], description='Required str'),
        'resolve_names': Param(True, type=['null', 'boolean'], description='Optional bool (default: True)'),
    },
)
def horizon_get_pool_entitlements():
    @task
    def get_pool_entitlements(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('get_pool_entitlements', params["conn_id"], **kwargs)

    get_pool_entitlements()


horizon_get_pool_entitlements()
