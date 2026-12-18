# dagsmith: v1
'Push a new golden image (snapshot) to an instant-clone pool\n\nUse list_base_vms and list_base_snapshots to find parent_vm_id / snapshot_id. logoff_policy: FORCE_LOGOFF or WAIT_FOR_LOGOFF.'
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

_ARGS = ('pool_name', 'parent_vm_id', 'snapshot_id', 'start_time_ms', 'logoff_policy', 'stop_on_first_error')
_REQUIRED = ('pool_name', 'parent_vm_id', 'snapshot_id',)


@dag(
    dag_id='horizon_push_image_to_pool',
    description='Push a new golden image (snapshot) to an instant-clone pool',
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
        'parent_vm_id': Param(None, type=['null', 'string'], description='Required str'),
        'snapshot_id': Param(None, type=['null', 'string'], description='Required str'),
        'start_time_ms': Param(None, type=['null', 'integer'], description='Optional Optional[int] (default: None)'),
        'logoff_policy': Param('WAIT_FOR_LOGOFF', type=['null', 'string'], description="Optional str (default: 'WAIT_FOR_LOGOFF')"),
        'stop_on_first_error': Param(True, type=['null', 'boolean'], description='Optional bool (default: True)'),
    },
)
def horizon_push_image_to_pool():
    @task
    def push_image_to_pool(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('push_image_to_pool', params["conn_id"], **kwargs)

    push_image_to_pool()


horizon_push_image_to_pool()
