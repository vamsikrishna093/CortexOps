from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import requests
from requests import Response, Session
from requests.auth import HTTPBasicAuth


class SplunkClientError(Exception):
    pass


@dataclass(slots=True)
class SplunkConfig:
    base_url: str
    username: str | None = None
    password: str | None = None
    bearer_token: str | None = None
    owner: str = "admin"
    app: str = "search"
    verify_ssl: bool = True
    timeout_seconds: float = 30.0

    @classmethod
    def from_env(cls) -> "SplunkConfig":
        base_url = os.getenv("SPLUNK_BASE_URL", "").rstrip("/")
        if not base_url:
            raise SplunkClientError("SPLUNK_BASE_URL is required")

        verify_ssl = os.getenv("SPLUNK_VERIFY_SSL", "true").lower() not in {
            "0",
            "false",
            "no",
        }

        timeout_value = os.getenv("SPLUNK_TIMEOUT_SECONDS", "30")
        try:
            timeout_seconds = float(timeout_value)
        except ValueError as exc:
            raise SplunkClientError("SPLUNK_TIMEOUT_SECONDS must be numeric") from exc

        return cls(
            base_url=base_url,
            username=os.getenv("SPLUNK_USERNAME"),
            password=os.getenv("SPLUNK_PASSWORD"),
            bearer_token=os.getenv("SPLUNK_BEARER_TOKEN"),
            owner=os.getenv("SPLUNK_OWNER", "admin"),
            app=os.getenv("SPLUNK_APP", "search"),
            verify_ssl=verify_ssl,
            timeout_seconds=timeout_seconds,
        )


def _build_session(config: SplunkConfig) -> Session:
    session = requests.Session()
    session.verify = config.verify_ssl

    if config.bearer_token:
        session.headers.update({"Authorization": f"Bearer {config.bearer_token}"})
    elif config.username and config.password:
        session.auth = HTTPBasicAuth(config.username, config.password)
    else:
        raise SplunkClientError(
            "Configure either SPLUNK_BEARER_TOKEN or SPLUNK_USERNAME/SPLUNK_PASSWORD"
        )

    session.headers.update({"Accept": "application/json"})
    return session


def _safe_json(response: Response) -> dict[str, Any]:
    try:
        payload = response.json()
    except ValueError as exc:
        raise SplunkClientError(
            f"Splunk returned non-JSON content for {response.request.url}"
        ) from exc

    if not isinstance(payload, dict):
        raise SplunkClientError(
            f"Unexpected Splunk payload type {type(payload).__name__} for {response.request.url}"
        )

    return payload


def _request(
    session: Session,
    config: SplunkConfig,
    method: str,
    path: str,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    url = f"{config.base_url}{path}"
    query_params = {"output_mode": "json"}
    if params:
        query_params.update(params)

    response = session.request(
        method=method,
        url=url,
        params=query_params,
        timeout=config.timeout_seconds,
    )

    try:
        response.raise_for_status()
    except requests.HTTPError as exc:
        message = response.text.strip()
        raise SplunkClientError(
            f"Splunk request failed with status {response.status_code}: {message}"
        ) from exc

    return _safe_json(response)


def _extract_entries(payload: dict[str, Any]) -> list[dict[str, Any]]:
    entries = payload.get("entry") or payload.get("entries") or []
    if isinstance(entries, list):
        return [entry for entry in entries if isinstance(entry, dict)]
    return []


def _extract_sid_from_entry(entry: dict[str, Any]) -> str | None:
    content = entry.get("content")
    if isinstance(content, dict):
        direct_sid = content.get("sid")
        if isinstance(direct_sid, str) and direct_sid:
            return direct_sid

        dispatch_sid = content.get("dispatchSid") or content.get("dispatch_sid")
        if isinstance(dispatch_sid, str) and dispatch_sid:
            return dispatch_sid

        dict_items = content.get("dict")
        if isinstance(dict_items, list):
            for item in dict_items:
                if not isinstance(item, dict):
                    continue
                if item.get("key") in {"sid", "dispatchSid", "dispatch_sid"}:
                    value = item.get("value")
                    if isinstance(value, str) and value:
                        return value

    sid = entry.get("sid")
    if isinstance(sid, str) and sid:
        return sid

    name = entry.get("name")
    if isinstance(name, str) and name:
        return name

    return None


def _is_scheduled_history_entry(entry: dict[str, Any]) -> bool:
    content = entry.get("content")
    if isinstance(content, dict):
        is_scheduled = content.get("isScheduled")
        if isinstance(is_scheduled, bool):
            return is_scheduled

    name = entry.get("name")
    return isinstance(name, str) and name.startswith("scheduler__")


def _select_latest_history_entry(history: list[dict[str, Any]]) -> dict[str, Any] | None:
    for entry in history:
        if _is_scheduled_history_entry(entry):
            return entry

    if history:
        return history[0]

    return None


def _extract_rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    results = payload.get("results")
    if isinstance(results, list):
        return [row for row in results if isinstance(row, dict)]

    rows = payload.get("rows")
    fields = payload.get("fields")
    if isinstance(rows, list) and isinstance(fields, list):
        normalized_rows: list[dict[str, Any]] = []
        for row in rows:
            if isinstance(row, list):
                normalized_rows.append(dict(zip(fields, row)))
        return normalized_rows

    return []


def get_saved_search_history(
    search_name: str,
    config: SplunkConfig | None = None,
    session: Session | None = None,
    count: int = 10,
) -> list[dict[str, Any]]:
    config = config or SplunkConfig.from_env()
    search_name_escaped = quote(search_name, safe="")
    owns_session = session is None
    session = session or _build_session(config)

    try:
        payload = _request(
            session=session,
            config=config,
            method="GET",
            path=(
                f"/servicesNS/{config.owner}/{config.app}/saved/searches/"
                f"{search_name_escaped}/history"
            ),
            params={"count": count},
        )
        return _extract_entries(payload)
    finally:
        if owns_session:
            session.close()


def get_latest_sid(
    search_name: str,
    config: SplunkConfig | None = None,
    session: Session | None = None,
) -> str:
    history = get_saved_search_history(
        search_name=search_name,
        config=config,
        session=session,
        count=10,
    )

    selected_entry = _select_latest_history_entry(history)

    if not selected_entry:
        raise SplunkClientError(f"No scheduled search history found for '{search_name}'")

    sid = _extract_sid_from_entry(selected_entry)
    if not sid:
        raise SplunkClientError(
            f"Scheduled search history for '{search_name}' does not contain a SID"
        )

    return sid


def get_results(
    sid: str,
    config: SplunkConfig | None = None,
    session: Session | None = None,
    count: int = 0,
) -> list[dict[str, Any]]:
    config = config or SplunkConfig.from_env()
    owns_session = session is None
    session = session or _build_session(config)

    try:
        payload = _request(
            session=session,
            config=config,
            method="GET",
            path=f"/services/search/jobs/{quote(sid, safe='')}/results",
            params={"count": count},
        )
        rows = _extract_rows(payload)
        if not rows:
            messages = payload.get("messages")
            if messages:
                raise SplunkClientError(f"Splunk returned no rows for SID '{sid}': {messages}")
        return rows
    finally:
        if owns_session:
            session.close()


def fetch_latest_results(
    search_name: str,
    config: SplunkConfig | None = None,
) -> list[dict[str, Any]]:
    config = config or SplunkConfig.from_env()
    session = _build_session(config)

    try:
        sid = get_latest_sid(search_name=search_name, config=config, session=session)
        return get_results(sid=sid, config=config, session=session)
    finally:
        session.close()