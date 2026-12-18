# dagsmith: v1
'Search AD users/groups known to Horizon\n\nSearch AD users/groups known to Horizon'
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

_ARGS = ('name_contains', 'max_results')
_REQUIRED = ('name_contains',)


@dag(
    dag_id='horizon_search_ad_users_or_groups',
    description='Search AD users/groups known to Horizon',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'name_contains': Param(None, type=['null', 'string'], description='Required str'),
        'max_results': Param(50, type=['null', 'integer'], description='Optional int (default: 50)'),
    },
)
def horizon_search_ad_users_or_groups():
    @task
    def search_ad_users_or_groups(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('search_ad_users_or_groups', params["conn_id"], **kwargs)

    search_ad_users_or_groups()


horizon_search_ad_users_or_groups()
