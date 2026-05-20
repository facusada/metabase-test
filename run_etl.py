import argparse
import csv
import logging
import os
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any
from urllib.parse import urljoin

import httpx
import mysql.connector
from mysql.connector.connection import MySQLConnection


# ============================================================
# 1) Imports/config
# ============================================================
@dataclass
class Config:
    jira_base_url: str
    jira_email: str
    jira_api_token: str
    jira_project_key: str
    jira_page_size: int

    kimai_base_url: str
    kimai_token: str
    kimai_user: str
    kimai_auth_mode: str
    kimai_page_size: int

    mysql_host: str
    mysql_port: int
    mysql_database: str
    mysql_user: str
    mysql_password: str

    http_timeout_seconds: int
    min_rows_jira: int
    min_rows_kimai: int
    verbose: bool
    clients_csv_path: str


# ============================================================
# 2) Helpers env/fechas/log
# ============================================================
def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def optional_env(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ETL Jira + Kimai -> MySQL")
    parser.add_argument("--from", dest="date_from", required=True, help="YYYY-MM-DD")
    parser.add_argument("--to", dest="date_to", required=True, help="YYYY-MM-DD")
    parser.add_argument("--only", choices=["jira", "kimai", "all"], default="all")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def parse_iso_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def setup_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def load_config() -> Config:
    return Config(
        jira_base_url=required_env("JIRA_BASE_URL"),
        jira_email=required_env("JIRA_EMAIL"),
        jira_api_token=required_env("JIRA_API_TOKEN"),
        jira_project_key=optional_env("JIRA_PROJECT_KEY", "SOP"),
        jira_page_size=int(optional_env("JIRA_PAGE_SIZE", "100")),
        kimai_base_url=required_env("KIMAI_BASE_URL"),
        kimai_token=required_env("KIMAI_TOKEN"),
        kimai_user=optional_env("KIMAI_USER", ""),
        kimai_auth_mode=optional_env("KIMAI_AUTH_MODE", "bearer").lower(),
        kimai_page_size=int(optional_env("KIMAI_PAGE_SIZE", "200")),
        mysql_host=required_env("MYSQL_HOST"),
        mysql_port=int(optional_env("MYSQL_PORT", "3306")),
        mysql_database=optional_env("ETL_MYSQL_DATABASE", optional_env("MYSQL_DATABASE", "reporting_analytics")),
        mysql_user=required_env("MYSQL_USER"),
        mysql_password=required_env("MYSQL_PASSWORD"),
        http_timeout_seconds=int(optional_env("HTTP_TIMEOUT_SECONDS", "60")),
        min_rows_jira=int(optional_env("MIN_ROWS_JIRA", "1")),
        min_rows_kimai=int(optional_env("MIN_ROWS_KIMAI", "1")),
        verbose=optional_env("VERBOSE", "false").lower() in {"1", "true", "yes", "on"},
        clients_csv_path=optional_env("CLIENTS_CSV_PATH", ""),
    )


def to_jira_datetime_start(d: date) -> str:
    return f"{d:%Y-%m-%d} 00:00"


def to_jira_datetime_end_exclusive(d: date) -> str:
    next_day = d + timedelta(days=1)
    return f"{next_day:%Y-%m-%d} 00:00"


def to_kimai_datetime_start(d: date) -> str:
    return f"{d:%Y-%m-%d}T00:00:00"


def to_kimai_datetime_end(d: date) -> str:
    return f"{d:%Y-%m-%d}T23:59:59"


def normalize_mysql_datetime(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        # Handle Jira style with offset like -0300
        if len(text) >= 5 and (text[-5] in {"+", "-"} and text[-3] != ":"):
            text = f"{text[:-2]}:{text[-2:]}"
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            return dt.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            return value
    return value


# ============================================================
# 3) Extract Jira (paginación)
# ============================================================
def jira_jql(project_key: str, date_from: date, date_to: date) -> str:
    return (
        f'project = "{project_key}" '
        f'AND createdDate >= "{to_jira_datetime_start(date_from)}" '
        f'AND createdDate < "{to_jira_datetime_end_exclusive(date_to)}" '
        "ORDER BY createdDate DESC"
    )


def extract_jira(cfg: Config, date_from: date, date_to: date) -> list[dict[str, Any]]:
    logging.info("[jira] extract start")
    jql = jira_jql(cfg.jira_project_key, date_from, date_to)
    url = urljoin(cfg.jira_base_url.rstrip("/") + "/", "rest/api/3/search/jql")

    params: dict[str, Any] = {
        "jql": jql,
        "maxResults": cfg.jira_page_size,
        "fields": "project,issuetype,status,priority,summary,assignee,reporter,created,updated,resolutiondate",
    }

    headers = {"Accept": "application/json"}
    issues: list[dict[str, Any]] = []
    page = 1
    next_page_token: str | None = None
    start_at = 0

    with httpx.Client(timeout=cfg.http_timeout_seconds) as client:
        while True:
            request_params = dict(params)
            if next_page_token:
                request_params["nextPageToken"] = next_page_token
            else:
                request_params["startAt"] = start_at

            resp = client.get(url, params=request_params, headers=headers, auth=(cfg.jira_email, cfg.jira_api_token))
            if resp.status_code >= 400:
                raise RuntimeError(f"Jira error {resp.status_code}: {resp.text[:500]}")

            data = resp.json()
            batch = data.get("issues", []) if isinstance(data, dict) else []
            issues.extend(batch)
            logging.info("[jira] page=%s batch=%s total_acc=%s", page, len(batch), len(issues))

            if not batch:
                break

            if "nextPageToken" in data:
                next_page_token = data.get("nextPageToken")
                is_last = bool(data.get("isLast", False))
                if is_last or not next_page_token:
                    break
            else:
                total = int(data.get("total", 0))
                max_results = int(data.get("maxResults", cfg.jira_page_size))
                current_start = int(data.get("startAt", start_at))
                start_at = current_start + max_results
                if len(issues) >= total:
                    break

            page += 1

    logging.info("[jira] extract done rows=%s", len(issues))
    return issues


# ============================================================
# 4) Extract Kimai (paginación; user=all; full=true)
# ============================================================
def kimai_headers(cfg: Config) -> dict[str, str]:
    headers = {"Accept": "application/json"}
    if cfg.kimai_auth_mode == "headers":
        if not cfg.kimai_user:
            raise RuntimeError("KIMAI_USER is required when KIMAI_AUTH_MODE=headers")
        headers["X-AUTH-USER"] = cfg.kimai_user
        headers["X-AUTH-TOKEN"] = cfg.kimai_token
        return headers

    if cfg.kimai_auth_mode == "auto" and cfg.kimai_user:
        headers["X-AUTH-USER"] = cfg.kimai_user
        headers["X-AUTH-TOKEN"] = cfg.kimai_token
        return headers

    headers["Authorization"] = f"Bearer {cfg.kimai_token}"
    return headers


def extract_kimai(cfg: Config, date_from: date, date_to: date) -> list[dict[str, Any]]:
    logging.info("[kimai] extract start")
    url = urljoin(cfg.kimai_base_url.rstrip("/") + "/", "api/timesheets")
    headers = kimai_headers(cfg)

    rows: list[dict[str, Any]] = []
    page = 1

    with httpx.Client(timeout=cfg.http_timeout_seconds) as client:
        while True:
            params = {
                "begin": to_kimai_datetime_start(date_from),
                "end": to_kimai_datetime_end(date_to),
                "user": "all",
                "full": "true",
                "page": page,
                "size": cfg.kimai_page_size,
            }
            resp = client.get(url, params=params, headers=headers)
            if resp.status_code >= 400:
                raise RuntimeError(f"Kimai error {resp.status_code}: {resp.text[:500]}")

            data = resp.json()
            if not isinstance(data, list):
                raise RuntimeError(f"Unexpected Kimai response shape: {type(data)}")

            batch = data
            rows.extend(batch)
            logging.info("[kimai] page=%s batch=%s total_acc=%s", page, len(batch), len(rows))

            if len(batch) < cfg.kimai_page_size:
                break

            page += 1

    logging.info("[kimai] extract done rows=%s", len(rows))
    return rows


# ============================================================
# 5) Transform Jira -> prd_jira
# ============================================================
def safe_get(d: dict[str, Any], *keys: str) -> Any:
    current: Any = d
    for key in keys:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def transform_jira(raw_issues: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    out: list[tuple[Any, ...]] = []
    for issue in raw_issues:
        fields = issue.get("fields", {})

        issue_id = issue.get("id")
        issue_key = issue.get("key")
        project_key = safe_get(fields, "project", "key")
        project_name = safe_get(fields, "project", "name")
        issue_type = safe_get(fields, "issuetype", "name")
        status = safe_get(fields, "status", "name")
        priority = safe_get(fields, "priority", "name")
        summary = fields.get("summary")
        assignee = safe_get(fields, "assignee", "displayName")
        reporter = safe_get(fields, "reporter", "displayName")
        created_at = normalize_mysql_datetime(fields.get("created"))
        updated_at = normalize_mysql_datetime(fields.get("updated"))
        resolved_at = normalize_mysql_datetime(fields.get("resolutiondate"))

        # Placeholders for business enrichment not available in raw APIs.
        sla = None
        modulo = None
        cliente = None

        out.append(
            (
                issue_id,
                issue_key,
                project_key,
                project_name,
                issue_type,
                status,
                priority,
                summary,
                assignee,
                reporter,
                created_at,
                updated_at,
                resolved_at,
                sla,
                modulo,
                cliente,
            )
        )

    logging.info("[jira] transform done rows=%s", len(out))
    return out


# ============================================================
# 6) Transform Kimai -> prd_clockify
# ============================================================
def transform_kimai(raw_entries: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    out: list[tuple[Any, ...]] = []
    for row in raw_entries:
        entry_id = row.get("id")

        project_name = None
        cliente = None
        project_obj = row.get("project")
        if isinstance(project_obj, dict):
            project_name = project_obj.get("name")
            customer_obj = project_obj.get("customer")
            if isinstance(customer_obj, dict):
                cliente = customer_obj.get("name")

        task_obj = row.get("activity")
        task_name = task_obj.get("name") if isinstance(task_obj, dict) else None

        user_obj = row.get("user")
        usuario = user_obj.get("alias") if isinstance(user_obj, dict) else None
        if not usuario and isinstance(user_obj, dict):
            usuario = user_obj.get("username")

        fecha_inicio = normalize_mysql_datetime(row.get("begin"))
        fecha_fin = normalize_mysql_datetime(row.get("end"))
        duracion_segundos = row.get("duration")
        facturable = row.get("billable")
        descripcion = row.get("description")

        tipo = None
        modulo = None
        vertical = None

        out.append(
            (
                entry_id,
                project_name,
                cliente,
                task_name,
                usuario,
                fecha_inicio,
                fecha_fin,
                duracion_segundos,
                tipo,
                facturable,
                modulo,
                vertical,
                descripcion,
            )
        )

    logging.info("[kimai] transform done rows=%s", len(out))
    return out


# ============================================================
# 7) Fuente prd_clientes
# ============================================================
def load_clientes_from_csv(path: str) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    with open(path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            cliente = (row.get("cliente") or "").strip()
            if not cliente:
                continue
            modulo_default = (row.get("modulo_default") or "").strip() or None
            vertical = (row.get("vertical") or "").strip() or None
            activo_raw = (row.get("activo") or "1").strip().lower()
            activo = 0 if activo_raw in {"0", "false", "no"} else 1
            rows.append((cliente, modulo_default, vertical, activo))
    return rows


def build_clientes(
    jira_rows: list[tuple[Any, ...]],
    kimai_rows: list[tuple[Any, ...]],
    cfg: Config,
) -> list[tuple[Any, ...]]:
    if cfg.clients_csv_path:
        if os.path.exists(cfg.clients_csv_path):
            rows = load_clientes_from_csv(cfg.clients_csv_path)
            logging.info("[clientes] loaded from csv rows=%s", len(rows))
            return rows
        logging.warning("[clientes] CLIENTS_CSV_PATH not found: %s", cfg.clients_csv_path)

    names: set[str] = set()
    for row in jira_rows:
        cliente = row[15]
        if cliente:
            names.add(str(cliente).strip())

    for row in kimai_rows:
        cliente = row[2]
        if cliente:
            names.add(str(cliente).strip())

    out = [(name, None, None, 1) for name in sorted(n for n in names if n)]
    logging.info("[clientes] built rows=%s", len(out))
    return out


# ============================================================
# 8) Validaciones pre-load (no truncar con vacío)
# ============================================================
def should_load_table(name: str, rows: list[tuple[Any, ...]], min_rows: int) -> bool:
    if len(rows) == 0:
        logging.warning("[%s] skip load: 0 rows", name)
        return False
    if len(rows) < min_rows:
        logging.warning("[%s] skip load: rows=%s < min_rows=%s", name, len(rows), min_rows)
        return False
    return True


# ============================================================
# 9) Load MySQL (TRUNCATE + INSERT)
# ============================================================
DDL_PRD_JIRA = """
CREATE TABLE IF NOT EXISTS prd_jira (
    issue_id VARCHAR(64),
    issue_key VARCHAR(64),
    project_key VARCHAR(64),
    project_name VARCHAR(255),
    issue_type VARCHAR(128),
    status VARCHAR(128),
    priority VARCHAR(128),
    summary TEXT,
    assignee VARCHAR(255),
    reporter VARCHAR(255),
    created_at DATETIME NULL,
    updated_at DATETIME NULL,
    resolved_at DATETIME NULL,
    sla VARCHAR(255),
    modulo VARCHAR(255),
    cliente VARCHAR(255)
)
"""

DDL_PRD_CLOCKIFY = """
CREATE TABLE IF NOT EXISTS prd_clockify (
    entry_id VARCHAR(64),
    project VARCHAR(255),
    cliente VARCHAR(255),
    task VARCHAR(255),
    usuario VARCHAR(255),
    fecha_inicio DATETIME NULL,
    fecha_fin DATETIME NULL,
    duracion_segundos BIGINT NULL,
    tipo VARCHAR(255),
    facturable BOOLEAN,
    modulo VARCHAR(255),
    vertical VARCHAR(255),
    descripcion TEXT
)
"""

DDL_PRD_CLIENTES = """
CREATE TABLE IF NOT EXISTS prd_clientes (
    cliente VARCHAR(255),
    modulo_default VARCHAR(255),
    vertical VARCHAR(255),
    activo TINYINT(1)
)
"""


def mysql_connect(cfg: Config) -> MySQLConnection:
    return mysql.connector.connect(
        host=cfg.mysql_host,
        port=cfg.mysql_port,
        database=cfg.mysql_database,
        user=cfg.mysql_user,
        password=cfg.mysql_password,
    )


def create_tables(conn: MySQLConnection) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL_PRD_JIRA)
        cur.execute(DDL_PRD_CLOCKIFY)
        cur.execute(DDL_PRD_CLIENTES)
    conn.commit()


def truncate_and_insert(conn: MySQLConnection, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
    placeholders = ",".join(["%s"] * len(columns))
    columns_csv = ",".join(columns)
    sql_insert = f"INSERT INTO {table} ({columns_csv}) VALUES ({placeholders})"

    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE {table}")
        cur.executemany(sql_insert, rows)

    conn.commit()
    logging.info("[%s] loaded rows=%s", table, len(rows))


def dry_run_summary(name: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
    logging.info("[dry-run] table=%s rows=%s cols=%s", name, len(rows), columns)


# ============================================================
# 10) CLI main
# ============================================================
def main() -> int:
    args = parse_args()
    cfg = load_config()
    setup_logging(cfg.verbose)

    date_from = parse_iso_date(args.date_from)
    date_to = parse_iso_date(args.date_to)
    if date_to < date_from:
        raise RuntimeError("--to must be >= --from")

    logging.info("ETL start from=%s to=%s only=%s dry_run=%s", date_from, date_to, args.only, args.dry_run)

    raw_jira: list[dict[str, Any]] = []
    raw_kimai: list[dict[str, Any]] = []

    if args.only in {"jira", "all"}:
        raw_jira = extract_jira(cfg, date_from, date_to)

    if args.only in {"kimai", "all"}:
        raw_kimai = extract_kimai(cfg, date_from, date_to)

    jira_rows = transform_jira(raw_jira) if raw_jira else []
    kimai_rows = transform_kimai(raw_kimai) if raw_kimai else []
    clientes_rows = build_clientes(jira_rows, kimai_rows, cfg)

    jira_cols = [
        "issue_id", "issue_key", "project_key", "project_name", "issue_type", "status",
        "priority", "summary", "assignee", "reporter", "created_at", "updated_at",
        "resolved_at", "sla", "modulo", "cliente",
    ]
    kimai_cols = [
        "entry_id", "project", "cliente", "task", "usuario", "fecha_inicio", "fecha_fin",
        "duracion_segundos", "tipo", "facturable", "modulo", "vertical", "descripcion",
    ]
    clientes_cols = ["cliente", "modulo_default", "vertical", "activo"]

    if args.dry_run:
        if args.only in {"jira", "all"}:
            dry_run_summary("prd_jira", jira_cols, jira_rows)
        if args.only in {"kimai", "all"}:
            dry_run_summary("prd_clockify", kimai_cols, kimai_rows)
        dry_run_summary("prd_clientes", clientes_cols, clientes_rows)
        logging.info("ETL dry-run done")
        return 0

    conn = mysql_connect(cfg)
    try:
        create_tables(conn)

        if args.only in {"jira", "all"} and should_load_table("prd_jira", jira_rows, cfg.min_rows_jira):
            truncate_and_insert(conn, "prd_jira", jira_cols, jira_rows)

        if args.only in {"kimai", "all"} and should_load_table("prd_clockify", kimai_rows, cfg.min_rows_kimai):
            truncate_and_insert(conn, "prd_clockify", kimai_cols, kimai_rows)

        if should_load_table("prd_clientes", clientes_rows, 1):
            truncate_and_insert(conn, "prd_clientes", clientes_cols, clientes_rows)

        logging.info("ETL done")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        logging.exception("ETL failed: %s", exc)
        sys.exit(1)
