from __future__ import annotations

from http import HTTPStatus
from typing import Any, TypeAlias

import gestalt
import requests
from google.api_core.exceptions import GoogleAPICallError
from google.cloud.bigquery import SchemaField

from internals.client import (
    MAX_QUERY_RESULTS_WAIT_MS,
    JSONValue,
    QueryRequest,
    QueryResultsRequest,
    execute_query,
    fetch_query_results,
    google_api_message,
    google_api_status,
)

ErrorResponse: TypeAlias = gestalt.Response[dict[str, str]]


class QueryInput(gestalt.Model):
    project_id: str = gestalt.field(description="GCP project ID")
    query: str = gestalt.field(description="SQL query to execute")
    dataset: str | None = gestalt.field(
        description="Optional default dataset for unqualified table names",
        default=None,
        required=False,
    )
    max_results: int = gestalt.field(
        description="Maximum number of rows to return",
        default=500,
        required=False,
    )
    timeout_seconds: int = gestalt.field(
        description="Query timeout in seconds",
        default=60,
        required=False,
    )
    use_legacy_sql: bool = gestalt.field(
        description="Use legacy SQL syntax",
        default=False,
        required=False,
    )


class QuerySchemaField(gestalt.Model):
    name: str
    type: str
    mode: str


class QueryOutput(gestalt.Model):
    schema: list[QuerySchemaField]
    rows: list[dict[str, JSONValue]]
    total_rows: int
    job_complete: bool


QueryResult: TypeAlias = QueryOutput | ErrorResponse


@gestalt.operation(description="Execute a BigQuery SQL query", tags=["bq", "sql"])
def query(input: QueryInput, req: gestalt.Request) -> QueryResult:
    try:
        result = execute_query(
            QueryRequest(
                access_token=req.token,
                project_id=_require_trimmed_text(input.project_id, "project_id"),
                dataset=_optional_trimmed_text(input.dataset),
                sql=_require_trimmed_text(input.query, "query"),
                max_results=input.max_results,
                timeout_seconds=input.timeout_seconds,
                use_legacy_sql=input.use_legacy_sql,
            )
        )
        return QueryOutput(
            schema=convert_schema(result.schema),
            rows=list(result.rows),
            total_rows=result.total_rows,
            job_complete=True,
        )
    except GoogleAPICallError as err:
        return gestalt.Response(
            status=google_api_status(err),
            body={"error": google_api_message(err)},
        )
    except ValueError as err:
        return gestalt.Response(
            status=HTTPStatus.BAD_REQUEST,
            body={"error": str(err)},
        )


class QueryResultsInput(gestalt.Model):
    project_id: str = gestalt.field(description="GCP project ID")
    job_id: str = gestalt.field(description="BigQuery job ID")
    location: str | None = gestalt.field(
        description="Job location, for example US",
        default=None,
        required=False,
    )
    maxResults: int | None = gestalt.field(
        description="Maximum number of rows to return",
        default=None,
        required=False,
    )
    pageToken: str | None = gestalt.field(
        description="Page token from a previous response",
        default=None,
        required=False,
    )
    startIndex: str | None = gestalt.field(
        description="Zero-based index of the first row to return",
        default=None,
        required=False,
    )
    timeoutMs: int | None = gestalt.field(
        description=(
            "Maximum time to wait for the job, in milliseconds. Capped at "
            f"{MAX_QUERY_RESULTS_WAIT_MS}; poll again while jobComplete is false."
        ),
        default=None,
        required=False,
    )


QueryResultsResult: TypeAlias = dict[str, Any] | ErrorResponse


@gestalt.operation(
    id="get_query_results",
    method="GET",
    description="Poll or page through BigQuery query job results",
)
def get_query_results(
    input: QueryResultsInput, req: gestalt.Request
) -> QueryResultsResult:
    try:
        return fetch_query_results(
            QueryResultsRequest(
                access_token=req.token,
                project_id=_require_trimmed_text(input.project_id, "project_id"),
                job_id=_require_trimmed_text(input.job_id, "job_id"),
                location=_optional_trimmed_text(input.location),
                max_results=input.maxResults,
                page_token=_optional_trimmed_text(input.pageToken),
                start_index=_optional_trimmed_text(input.startIndex),
                timeout_ms=input.timeoutMs,
            )
        )
    except GoogleAPICallError as err:
        return gestalt.Response(
            status=google_api_status(err),
            body={"error": google_api_message(err)},
        )
    except requests.Timeout:
        return gestalt.Response(
            status=HTTPStatus.GATEWAY_TIMEOUT,
            body={"error": "BigQuery did not respond in time"},
        )
    except requests.RequestException:
        return gestalt.Response(
            status=HTTPStatus.BAD_GATEWAY,
            body={"error": "Could not reach BigQuery"},
        )
    except ValueError as err:
        return gestalt.Response(
            status=HTTPStatus.BAD_REQUEST,
            body={"error": str(err)},
        )


def convert_schema(schema: tuple[SchemaField, ...]) -> list[QuerySchemaField]:
    return [
        QuerySchemaField(
            name=field.name,
            type=field.field_type,
            mode=field.mode or "NULLABLE",
        )
        for field in schema
    ]


def _require_trimmed_text(value: str, field_name: str) -> str:
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{field_name} is required")
    return normalized


def _optional_trimmed_text(value: str | None) -> str | None:
    if value is None:
        return None
    return value.strip() or None
