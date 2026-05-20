import os
from datetime import date
from urllib.parse import urljoin

import httpx
from fastapi import FastAPI, HTTPException, Query, Request, Response
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(title="Jira API Test")


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise HTTPException(status_code=500, detail=f"Missing env var: {name}")
    return value


def _current_month_dates() -> tuple[date, date]:
    today = date.today()
    month_start = today.replace(day=1)
    if month_start.month == 12:
        next_month_start = date(month_start.year + 1, 1, 1)
    else:
        next_month_start = date(month_start.year, month_start.month + 1, 1)
    month_end = next_month_start.fromordinal(next_month_start.toordinal() - 1)
    return month_start, month_end


def _build_sop_created_jql(start_date: date, end_date: date) -> str:
    end_exclusive = end_date.fromordinal(end_date.toordinal() + 1)
    return (
        f'project = "SOP" AND createdDate >= "{start_date:%Y-%m-%d}" '
        f'AND createdDate < "{end_exclusive:%Y-%m-%d}" '
        "ORDER BY createdDate DESC"
    )


@app.get("/jira/raw")
async def jira_raw(
    request: Request,
    jira_path: str = Query("/rest/api/3/search/jql", description="Jira REST path"),
    start_date: date | None = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: date | None = Query(None, description="End date (YYYY-MM-DD)"),
) -> Response:
    base_url = _required_env("JIRA_BASE_URL").rstrip("/") + "/"
    email = _required_env("JIRA_EMAIL")
    token = _required_env("JIRA_API_TOKEN")

    url = urljoin(base_url, jira_path.lstrip("/"))
    headers = {"Accept": "application/json"}

    # Forward all query params except internal controls
    passthrough_params = dict(request.query_params)
    passthrough_params.pop("jira_path", None)
    passthrough_params.pop("fetch_all", None)
    passthrough_params.pop("page_size", None)
    passthrough_params.pop("start_date", None)
    passthrough_params.pop("end_date", None)
    passthrough_params.pop("jql", None)

    # Always query SOP; date range can be passed by query params.
    if jira_path.rstrip("/") == "/rest/api/3/search/jql":
        if start_date is None or end_date is None:
            default_start, default_end = _current_month_dates()
            start_date = start_date or default_start
            end_date = end_date or default_end
        if end_date < start_date:
            raise HTTPException(status_code=400, detail="end_date must be >= start_date")
        passthrough_params["jql"] = _build_sop_created_jql(start_date, end_date)
        # Ask Jira for fields that let us match the Service Desk list.
        passthrough_params.setdefault("fields", "created")
    passthrough_params.setdefault("maxResults", "100")

    async with httpx.AsyncClient(timeout=60.0) as client:
        jira_response = await client.get(
            url,
            params=passthrough_params,
            headers=headers,
            auth=(email, token),
        )

    return Response(
        content=jira_response.content,
        status_code=jira_response.status_code,
        media_type=jira_response.headers.get("content-type"),
    )


@app.get("/kimai/raw")
async def kimai_raw(
    request: Request,
    kimai_path: str = Query("/api/timesheets", description="Kimai API path"),
) -> Response:
    base_url = _required_env("KIMAI_BASE_URL").rstrip("/") + "/"
    token = _required_env("KIMAI_TOKEN")
    user = os.getenv("KIMAI_USER", "").strip()
    auth_mode = os.getenv("KIMAI_AUTH_MODE", "auto").strip().lower()

    url = urljoin(base_url, kimai_path.lstrip("/"))
    headers = {"Accept": "application/json"}
    if auth_mode == "bearer":
        headers["Authorization"] = f"Bearer {token}"
    elif auth_mode == "headers":
        if not user:
            raise HTTPException(
                status_code=500,
                detail="KIMAI_USER is required when KIMAI_AUTH_MODE=headers",
            )
        headers["X-AUTH-USER"] = user
        headers["X-AUTH-TOKEN"] = token
    else:
        # auto: prefer header auth when user is available, else bearer
        if user:
            headers["X-AUTH-USER"] = user
            headers["X-AUTH-TOKEN"] = token
        else:
            headers["Authorization"] = f"Bearer {token}"

    passthrough_params = dict(request.query_params)
    passthrough_params.pop("kimai_path", None)
    passthrough_params.setdefault("begin", "2026-01-20T00:00:00")
    passthrough_params.setdefault("end", "2026-05-20T23:59:59")
    passthrough_params.setdefault("user", "all")
    passthrough_params.setdefault("full", "true")
    passthrough_params.setdefault("page", "1")
    passthrough_params.setdefault("size", "200")

    async with httpx.AsyncClient(timeout=60.0) as client:
        kimai_response = await client.get(
            url,
            params=passthrough_params,
            headers=headers,
        )

    return Response(
        content=kimai_response.content,
        status_code=kimai_response.status_code,
        media_type=kimai_response.headers.get("content-type"),
    )
