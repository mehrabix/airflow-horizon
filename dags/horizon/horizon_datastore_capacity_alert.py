# dagsmith: v1
'Datastores with less free space than a percentage\n\nDatastores with less free space than a percentage'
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

_ARGS = ('vcenter_id', 'host_or_cluster_id', 'min_free_percent')
_REQUIRED = ('vcenter_id', 'host_or_cluster_id',)


@dag(
    dag_id='horizon_datastore_capacity_alert',
    description='Datastores with less free space than a percentage',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'vcenter_id': Param(None, type=['null', 'string'], description='Required str'),
        'host_or_cluster_id': Param(None, type=['null', 'string'], description='Required str'),
        'min_free_percent': Param(15, type=['null', 'number'], description='Optional float (default: 15)'),
    },
)
def horizon_datastore_capacity_alert():
    @task
    def datastore_capacity_alert(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('datastore_capacity_alert', params["conn_id"], **kwargs)

    datastore_capacity_alert()


horizon_datastore_capacity_alert()
