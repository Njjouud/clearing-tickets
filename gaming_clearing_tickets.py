"""
Airflow DAG: clearing_backlog_gaming

NEW DAG. Rewards & Loyalty -- Gaming Operation (Spin the Wheel) tickets,
handled per the Gaming Operation booklet / Master SOP:
  rules  -> services/rules.py (_load_gaming_rules)
  data   -> services/sql/gaming/fetch_gaming_transaction.sql
  engine -> services/products/gaming.py
Customer replies are drafts pending Gaming Operation approval.

Flow: extract tickets (OCI queue 'Gaming' + the Sprinklr export table)
      -> gaming engine (selected transaction -> eligibility -> GOC status)
      -> write
         matched     -> GAMING_TARGET_TABLE
         not matched -> GAMING_NO_MATCH_TABLE (human review)

Trigger params (or dag_run.conf):
  limit            -> max tickets per source, default 50
  lookback_days    -> 0 = no date filter, default 30 (sources with a date)
  source           -> "all" (default) / "oci" / "sprinklr"
  include_resolved -> default False (resolved tickets are skipped)
  transaction_ids  -> optional list (or comma-separated text) of
                      transaction ids to process only those (testing)
  sr_number        -> reprocess one ticket by number
  max_workers, write_retry_attempts, write_retry_delay_seconds
                   -> same as the other DAGs
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


def _project_root() -> Path:
    here = Path(__file__).resolve().parent
    for path in (here, here / "clearing-tickets", here / "clearing_tickets"):
        if (path / "config.py").exists() and (path / "dag_pipeline").exists():
            return path
    return here


_ROOT = _project_root()
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from dag_pipeline.dag_common import (  # noqa: E402
    TICKET_COLUMNS,
    _jsonable,
    _pick,
    _safe_run_id,
    _sql_str,
    process_tickets_task,
    run_query,
    write_results_task,
)

PRODUCT = "gaming"

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _as_bool(value) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y"}
    return bool(value)


def _as_id_list(value) -> list[str]:
    if not value:
        return []
    if isinstance(value, str):
        value = value.split(",")
    return [str(v).strip() for v in value if str(v).strip()]


def _in_list(column: str, ids: list[str]) -> str:
    return f"{column} IN ({', '.join(chr(39) + _sql_str(i) + chr(39) for i in ids)})"


# ---------------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------------

def _oci_sql(*, limit, lookback_days, include_resolved, sr_number, transaction_ids) -> str:
    from config import GAMING_OCI_QUEUE, TICKETS_TABLE

    queue = _sql_str(GAMING_OCI_QUEUE)
    if sr_number:
        return f"""
        SELECT {TICKET_COLUMNS}
        FROM {TICKETS_TABLE} t
        WHERE t.SrNumber = '{_sql_str(sr_number)}'
          AND t.QueueName = '{queue}'
        LIMIT 1
        """
    id_filter = f"AND {_in_list('t.TransactionID_c', transaction_ids)}" if transaction_ids else ""
    return f"""
        SELECT {TICKET_COLUMNS}
        FROM {TICKETS_TABLE} t
        WHERE t.QueueName = '{queue}'
          AND t.TransactionID_c IS NOT NULL
          AND TRIM(t.TransactionID_c) != ''
          AND (
                {1 if include_resolved else 0} = 1
             OR t.StatusTypeCd != 'ORA_SVC_RESOLVED'
             OR t.StatusTypeCd IS NULL
          )
          AND (
                {int(lookback_days)} = 0
             OR t.CreationDate >= DATE_SUB(CURRENT_DATE(), INTERVAL {int(lookback_days)} DAY)
          )
          {id_filter}
        ORDER BY t.CreationDate DESC
        LIMIT {int(limit)}
        """


def _sprinklr_config() -> dict | None:
    from config import SPRINKLR_GAMING

    cfg = SPRINKLR_GAMING or {}
    if not cfg.get("table"):
        return None
    cols = cfg.get("columns") or {}
    missing = [k for k in ("TransactionID_c", "BaraqInternalID_c", "SrNumber") if not cols.get(k)]
    if missing:
        raise ValueError(f"config.SPRINKLR_GAMING is missing required column mapping(s): {missing}")
    return cfg


def _sprinklr_sql(cfg: dict, *, limit, lookback_days, include_resolved, sr_number, transaction_ids) -> str:
    cols = cfg["columns"]

    def col(name: str) -> str:
        return f"s.`{cols[name]}`" if cols.get(name) else "NULL"

    names = ("SrId", "SrNumber", "CreationDate", "ProblemDescription", "StatusTypeCd",
             "StatusTypeCdMeaning", "BaraqInternalID_c", "QueueName",
             "CategoryLevel2_c", "CategoryLevel3_c", "TransactionID_c")
    select = ",\n          ".join(f"{col(n)} AS {n}" for n in names)
    select += ",\n          'Rewards & Loyalty' AS CategoryLevel1_c"

    where = [f"{col('TransactionID_c')} IS NOT NULL",
             f"TRIM({col('TransactionID_c')}) != ''",
             f"{col('BaraqInternalID_c')} IS NOT NULL"]
    if cfg.get("category_column") and cfg.get("category_value"):
        where.append(f"TRIM(s.`{cfg['category_column']}`) = '{_sql_str(cfg['category_value'])}'")

    if sr_number:
        where.append(f"{col('SrNumber')} = '{_sql_str(sr_number)}'")
        return f"SELECT DISTINCT {select}\nFROM {cfg['table']} s\nWHERE {' AND '.join(where)}\nLIMIT 1"

    resolved = [v for v in (cfg.get("resolved_values") or []) if v]
    if resolved and cols.get("StatusTypeCd") and not include_resolved:
        values = ", ".join(f"'{_sql_str(v)}'" for v in resolved)
        where.append(f"({col('StatusTypeCd')} IS NULL OR {col('StatusTypeCd')} NOT IN ({values}))")
    if cols.get("CreationDate") and int(lookback_days):
        where.append(f"{col('CreationDate')} >= DATE_SUB(CURRENT_DATE(), INTERVAL {int(lookback_days)} DAY)")
    if transaction_ids:
        where.append(_in_list(col("TransactionID_c"), transaction_ids))
    order = f"ORDER BY {col('CreationDate')} DESC" if cols.get("CreationDate") else ""
    return (f"SELECT DISTINCT {select}\nFROM {cfg['table']} s\n"
            f"WHERE {' AND '.join(where)}\n{order}\nLIMIT {int(limit)}")


def extract_tickets_task(**context):
    limit = int(_pick(context, "limit", 50))
    lookback_days = int(_pick(context, "lookback_days", 30))
    include_resolved = _as_bool(_pick(context, "include_resolved", False))
    source = str(_pick(context, "source", "all") or "all").strip().lower()
    if source not in {"all", "oci", "sprinklr"}:
        raise ValueError(f"source must be all / oci / sprinklr, got {source!r}")
    sr_number = _pick(context, "sr_number", "") or None
    if isinstance(sr_number, str):
        sr_number = sr_number.strip() or None
    transaction_ids = _as_id_list(_pick(context, "transaction_ids", None))

    opts = dict(limit=limit, lookback_days=lookback_days, include_resolved=include_resolved,
                sr_number=sr_number, transaction_ids=transaction_ids)
    tickets: list[dict] = []
    counts: dict[str, int] = {}

    if source in {"all", "oci"}:
        rows = run_query(_oci_sql(**opts))
        for t in rows:
            t["source"] = "oci"
        counts["oci"] = len(rows)
        tickets.extend(rows)

    if source in {"all", "sprinklr"}:
        cfg = _sprinklr_config()
        if cfg is None:
            if source == "sprinklr":
                raise ValueError("Sprinklr is switched off: config.SPRINKLR_GAMING['table'] is None")
            print("Sprinklr source switched off (config.SPRINKLR_GAMING) -- skipped")
        elif not (sr_number and tickets):
            rows = run_query(_sprinklr_sql(cfg, **opts))
            for t in rows:
                t["source"] = "sprinklr"
            counts["sprinklr"] = len(rows)
            tickets.extend(rows)

    for t in tickets:
        t["product"] = PRODUCT

    meta = {
        "limit": limit,
        "lookback_days": lookback_days,
        "source": source,
        "include_resolved": include_resolved,
        "sr_number": sr_number,
        "transaction_ids": transaction_ids,
        "run_id": _safe_run_id(context),
        "ticket_count": len(tickets),
        "source_counts": counts,
    }
    ti = context["ti"]
    ti.xcom_push(key="extract_meta", value=meta)
    ti.xcom_push(key="tickets", value=_jsonable(tickets))
    print(f"Extracted {len(tickets)} gaming tickets {counts}")
    return meta


def write_gaming_results_task(**context):
    from config import GAMING_TARGET_TABLE, GAMING_NO_MATCH_TABLE

    return write_results_task(
        target_table=GAMING_TARGET_TABLE,
        no_match_table=GAMING_NO_MATCH_TABLE,
        **context,
    )


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

with DAG(
    dag_id="clearing_backlog_gaming",
    default_args=DEFAULT_ARGS,
    schedule_interval="*/30 * * * *",
    start_date=datetime(2026, 11, 29),
    catchup=False,
    max_active_runs=1,
    tags=["crm", "rules-engine", "backlog", "gaming"],
    params={
        "limit": 50,
        "lookback_days": 30,
        "source": "all",
        "include_resolved": False,
        "transaction_ids": "",
        "sr_number": "",
        "max_workers": 4,
        "write_retry_attempts": 3,
        "write_retry_delay_seconds": 30,
    },
) as dag:

    t_extract = PythonOperator(
        task_id="extract_tickets",
        python_callable=extract_tickets_task,
    )
    t_process = PythonOperator(
        task_id="process_tickets",
        python_callable=process_tickets_task,
        retries=0,
    )
    t_write = PythonOperator(
        task_id="write_results",
        python_callable=write_gaming_results_task,
        retries=0,
    )

    t_extract >> t_process >> t_write
