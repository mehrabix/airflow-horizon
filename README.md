# Airflow Horizon Workflows

Airflow 3 DAGs for VMware Horizon. Each Horizon task is exposed as its own
single-task workflow, with parameter forms generated from the task signature
(one DAG per script from `windmill-horizon`).

## Repository layout

```
dags/
  horizon/
    horizon_<task>.py          # 141 individual workflow DAGs
  .horizon_lib/
    horizon_tasks.zip          # shared Horizon client/task helper package
```

- Each DAG is manually triggered (`schedule=None`), unpaused on creation, and
  tagged `["horizon", "vmware"]`.
- `horizon/<task>.py` under `dags/` is discovered by Airflow and DagSmith.
- The helper zip is kept in a hidden directory so DagSmith only lists the
  workflow files as DAGs.
- DAG `params` mirror each task's `main()` function arguments, including
  required/optional flags, types, defaults and descriptions.

The Argo Workflows equivalent of these 141 workflows lives in
[`argo-horizon-workflows`](https://github.com/mehrabix/argo-horizon-workflows)
and is deployed from Git by
[`argo-workflows-keycloak-totp`](https://github.com/mehrabix/argo-workflows-keycloak-totp).

## Airflow connection

Tasks that call the Horizon REST API read the Airflow Connection
`horizon_default` (type HTTP or Generic):

| Field | Value |
|---|---|
| Host | `https://horizon-cs01.example.com` |
| Login | service account (without domain) |
| Password | service account password |
| Extra | `{"domain": "CORP", "verify_ssl": true}` |

Tasks with destructive behavior default to `dry_run=True` where supported.
No credentials or secrets are stored in this repository.

## DagSmith

Open DagSmith at `/plugin/dagsmith` in Airflow. Open any
`horizon/horizon_<task>.py` file to see its single visual node and generated
parameter form.

## Airflow deployment

The Kubernetes Airflow deployment (`mehrabix/airflow-totp-k8s`) uses the Helm
chart `dags.gitSync` feature to pull this repository:

- Repository: `https://github.com/mehrabix/airflow-horizon.git`
- Branch: `main`
- DAGs subpath: `dags`

Git-sync writes the checkout under `/opt/airflow/dags/repo`, and Airflow's
`dags_folder` points at `/opt/airflow/dags/repo/dags`.

## Related repositories

- [`airflow-totp-k8s`](https://github.com/mehrabix/airflow-totp-k8s) — Kubernetes Airflow deployment (TOTP, DagSmith, git-sync) that pulls this repository.
- [`airflow-totp`](https://github.com/mehrabix/airflow-totp) — local Docker Compose Airflow with TOTP + DagSmith.
- [`argo-horizon-workflows`](https://github.com/mehrabix/argo-horizon-workflows) — the same 141 Horizon workflows as Argo `WorkflowTemplate`s.
- [`argo-workflows-keycloak-totp`](https://github.com/mehrabix/argo-workflows-keycloak-totp) — Argo Workflows + Keycloak TOTP deployment that git-syncs `argo-horizon-workflows`.
