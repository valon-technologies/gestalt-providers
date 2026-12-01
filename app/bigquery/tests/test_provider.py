import datetime as dt
import json
import unittest
from collections.abc import Mapping
from http import HTTPStatus
from typing import Any, cast
from unittest import mock

import gestalt
import requests
from google.api_core.exceptions import BadRequest, GoogleAPICallError
from google.cloud.bigquery import DatasetReference, SchemaField

import internals.client as client_module
import provider as provider_module


class QueryProviderTests(unittest.TestCase):
    def test_query_rejects_missing_project_id(self) -> None:
        result = provider_module.query(
            provider_module.QueryInput(project_id=" ", query="SELECT 1"),
            gestalt.Request(token="token"),
        )

        self.assertIsInstance(result, gestalt.Response)
        response = cast(gestalt.Response[dict[str, str]], result)
        self.assertEqual(response.status, HTTPStatus.BAD_REQUEST)
        self.assertEqual(response.body, {"error": "project_id is required"})

    def test_query_rejects_missing_query(self) -> None:
        result = provider_module.query(
            provider_module.QueryInput(project_id="serviceone", query=" "),
            gestalt.Request(token="token"),
        )

        self.assertIsInstance(result, gestalt.Response)
        response = cast(gestalt.Response[dict[str, str]], result)
        self.assertEqual(response.status, HTTPStatus.BAD_REQUEST)
        self.assertEqual(response.body, {"error": "query is required"})

    def test_query_returns_structured_bad_request(self) -> None:
        client = mock.Mock()
        client.query.side_effect = BadRequest(
            'Table "loans" must be qualified with a dataset (e.g. dataset.table).'
        )

        with mock.patch.object(client_module.bigquery, "Client") as client_cls:
            client_cls.return_value.__enter__.return_value = client

            result = provider_module.query(
                provider_module.QueryInput(
                    project_id="serviceone", query="SELECT COUNT(1) FROM loans"
                ),
                gestalt.Request(token="token"),
            )

        self.assertIsInstance(result, gestalt.Response)
        response = cast(gestalt.Response[dict[str, str]], result)
        self.assertEqual(response.status, HTTPStatus.BAD_REQUEST)
        self.assertEqual(
            response.body,
            {
                "error": 'Table "loans" must be qualified with a dataset (e.g. dataset.table).'
            },
        )

    def test_query_returns_generic_google_api_failure_as_500(self) -> None:
        client = mock.Mock()
        client.query.side_effect = GoogleAPICallError("generic issue")

        with mock.patch.object(client_module.bigquery, "Client") as client_cls:
            client_cls.return_value.__enter__.return_value = client

            result = provider_module.query(
                provider_module.QueryInput(project_id="serviceone", query="SELECT 1"),
                gestalt.Request(token="token"),
            )

        self.assertIsInstance(result, gestalt.Response)
        response = cast(gestalt.Response[dict[str, str]], result)
        self.assertEqual(response.status, HTTPStatus.INTERNAL_SERVER_ERROR)
        self.assertEqual(response.body, {"error": "generic issue"})

    def test_query_success_preserves_existing_output_shape(self) -> None:
        iterator = FakeIterator(
            rows=[
                {
                    "count": 1,
                    "amount": client_module.decimal.Decimal("12.50"),
                    "blob": b"hi",
                }
            ],
            schema=[
                SchemaField("count", "INT64"),
                SchemaField("amount", "NUMERIC"),
                SchemaField("blob", "BYTES"),
            ],
            total_rows=1,
        )
        job = mock.Mock()
        job.result.return_value = iterator
        client = mock.Mock()
        client.query.return_value = job

        with mock.patch.object(client_module.bigquery, "Client") as client_cls:
            client_cls.return_value.__enter__.return_value = client

            result = provider_module.query(
                provider_module.QueryInput(project_id="serviceone", query="SELECT 1"),
                gestalt.Request(token="token"),
            )

        output = cast(provider_module.QueryOutput, result)
        self.assertEqual(output.total_rows, 1)
        self.assertEqual(output.rows, [{"count": 1, "amount": "12.50", "blob": "aGk="}])
        self.assertEqual(output.schema[0].name, "count")
        self.assertEqual(output.schema[1].name, "amount")
        self.assertEqual(output.schema[2].name, "blob")
        self.assertTrue(output.job_complete)

    def test_query_applies_max_results_as_row_limit(self) -> None:
        iterator = FakeIterator(
            rows=[{"count": 1}, {"count": 2}],
            schema=[SchemaField("count", "INT64")],
            total_rows=2,
        )
        job = mock.Mock()
        job.result.return_value = iterator
        client = mock.Mock()
        client.query.return_value = job

        with mock.patch.object(client_module.bigquery, "Client") as client_cls:
            client_cls.return_value.__enter__.return_value = client

            result = provider_module.query(
                provider_module.QueryInput(
                    project_id="serviceone",
                    query="SELECT 1",
                    max_results=1,
                ),
                gestalt.Request(token="token"),
            )

        output = cast(provider_module.QueryOutput, result)
        self.assertEqual(output.rows, [{"count": 1}])

    def test_query_sanitizes_nested_rows_and_non_finite_floats(self) -> None:
        iterator = FakeIterator(
            rows=[
                {
                    "child": FakeRow(
                        {
                            "amount": client_module.decimal.Decimal("3.14"),
                            "day": dt.date(2026, 5, 1),
                        }
                    ),
                    "children": [FakeRow({"payload": b"ok"})],
                    "nan_value": float("nan"),
                    "positive_infinity": float("inf"),
                    "negative_infinity": float("-inf"),
                }
            ],
            schema=[
                SchemaField("child", "RECORD"),
                SchemaField("children", "RECORD", mode="REPEATED"),
                SchemaField("nan_value", "FLOAT64"),
                SchemaField("positive_infinity", "FLOAT64"),
                SchemaField("negative_infinity", "FLOAT64"),
            ],
            total_rows=1,
        )
        job = mock.Mock()
        job.result.return_value = iterator
        client = mock.Mock()
        client.query.return_value = job

        with mock.patch.object(client_module.bigquery, "Client") as client_cls:
            client_cls.return_value.__enter__.return_value = client

            result = provider_module.query(
                provider_module.QueryInput(project_id="serviceone", query="SELECT 1"),
                gestalt.Request(token="token"),
            )

        output = cast(provider_module.QueryOutput, result)
        self.assertEqual(
            output.rows,
            [
                {
                    "child": {"amount": "3.14", "day": "2026-05-01"},
                    "children": [{"payload": "b2s="}],
                    "nan_value": "NaN",
                    "positive_infinity": "Infinity",
                    "negative_infinity": "-Infinity",
                }
            ],
        )

    def test_query_sets_default_dataset_when_provided(self) -> None:
        iterator = FakeIterator(rows=[], schema=[], total_rows=0)
        job = mock.Mock()
        job.result.return_value = iterator
        client = mock.Mock()
        client.query.return_value = job

        with (
            mock.patch.object(client_module.bigquery, "Client") as client_cls,
            mock.patch.object(
                client_module, "QueryJobConfig", side_effect=lambda **kwargs: kwargs
            ) as query_job_config,
        ):
            client_cls.return_value.__enter__.return_value = client

            provider_module.query(
                provider_module.QueryInput(
                    project_id="serviceone",
                    dataset=" reporting ",
                    query="SELECT * FROM loans",
                ),
                gestalt.Request(token="token"),
            )

        default_dataset = query_job_config.call_args.kwargs["default_dataset"]
        self.assertIsInstance(default_dataset, DatasetReference)
        self.assertEqual(default_dataset.project, "serviceone")
        self.assertEqual(default_dataset.dataset_id, "reporting")

    def test_query_leaves_default_dataset_unset_when_missing(self) -> None:
        iterator = FakeIterator(rows=[], schema=[], total_rows=0)
        job = mock.Mock()
        job.result.return_value = iterator
        client = mock.Mock()
        client.query.return_value = job

        with (
            mock.patch.object(client_module.bigquery, "Client") as client_cls,
            mock.patch.object(
                client_module, "QueryJobConfig", side_effect=lambda **kwargs: kwargs
            ) as query_job_config,
        ):
            client_cls.return_value.__enter__.return_value = client

            provider_module.query(
                provider_module.QueryInput(
                    project_id="serviceone", query="SELECT * FROM reporting.loans"
                ),
                gestalt.Request(token="token"),
            )

        self.assertIsNone(query_job_config.call_args.kwargs["default_dataset"])


class QueryResultsProviderTests(unittest.TestCase):
    def call(
        self,
        response: requests.Response | Exception,
        job_id: str = "job_123",
        location: str | None = None,
        maxResults: int | None = None,
        pageToken: str | None = None,
        startIndex: str | None = None,
        timeoutMs: int | None = None,
    ) -> tuple[object, mock.Mock]:
        with mock.patch.object(client_module.requests, "get") as get:
            if isinstance(response, Exception):
                get.side_effect = response
            else:
                get.return_value = response
            result = provider_module.get_query_results(
                provider_module.QueryResultsInput(
                    project_id="serviceone",
                    job_id=job_id,
                    location=location,
                    maxResults=maxResults,
                    pageToken=pageToken,
                    startIndex=startIndex,
                    timeoutMs=timeoutMs,
                ),
                gestalt.Request(token="token"),
            )
        return result, get

    def test_returns_the_job_results_unchanged(self) -> None:
        body = {"jobComplete": True, "totalRows": "2", "rows": [{"f": [{"v": "1"}]}]}

        result, get = self.call(json_response(HTTPStatus.OK, body))

        self.assertEqual(result, body)
        url = get.call_args.args[0]
        self.assertEqual(
            url,
            "https://bigquery.googleapis.com/bigquery/v2/projects/serviceone/queries/job_123",
        )
        self.assertEqual(
            get.call_args.kwargs["headers"], {"Authorization": "Bearer token"}
        )

    def test_caps_a_wait_longer_than_gestaltd_allows(self) -> None:
        _, get = self.call(
            json_response(HTTPStatus.OK, {"jobComplete": False}), timeoutMs=60000
        )

        self.assertEqual(
            get.call_args.kwargs["params"],
            {"timeoutMs": client_module.MAX_QUERY_RESULTS_WAIT_MS},
        )
        self.assertLess(client_module.MAX_QUERY_RESULTS_WAIT_MS, 30_000)

    def test_passes_through_a_wait_within_the_cap(self) -> None:
        _, get = self.call(
            json_response(HTTPStatus.OK, {"jobComplete": False}), timeoutMs=10000
        )

        self.assertEqual(get.call_args.kwargs["params"], {"timeoutMs": 10000})

    def test_sends_only_the_options_the_caller_set(self) -> None:
        _, get = self.call(
            json_response(HTTPStatus.OK, {"jobComplete": True}),
            location=" US ",
            maxResults=50,
            pageToken="next",
            startIndex="100",
        )

        self.assertEqual(
            get.call_args.kwargs["params"],
            {
                "location": "US",
                "maxResults": 50,
                "pageToken": "next",
                "startIndex": "100",
            },
        )

    def test_encodes_ids_that_are_not_url_safe(self) -> None:
        _, get = self.call(json_response(HTTPStatus.OK, {}), job_id="a/b c")

        self.assertTrue(get.call_args.args[0].endswith("/queries/a%2Fb%20c"))

    def test_rejects_a_missing_job_id(self) -> None:
        result, get = self.call(json_response(HTTPStatus.OK, {}), job_id=" ")

        self.assertEqual(
            result,
            gestalt.Response(
                status=HTTPStatus.BAD_REQUEST, body={"error": "job_id is required"}
            ),
        )
        get.assert_not_called()

    def test_returns_the_google_error_with_its_status(self) -> None:
        result, _ = self.call(
            json_response(
                HTTPStatus.NOT_FOUND,
                {
                    "error": {
                        "code": 404,
                        "message": "Not found: Job serviceone:job_123",
                    }
                },
            )
        )

        self.assertEqual(
            result,
            gestalt.Response(
                status=HTTPStatus.NOT_FOUND,
                body={
                    "error": "GET https://bigquery.googleapis.com/bigquery/v2/projects/serviceone/queries/job_123: Not found: Job serviceone:job_123"
                },
            ),
        )

    def test_reports_a_google_timeout_as_gateway_timeout(self) -> None:
        result, _ = self.call(requests.Timeout())

        self.assertEqual(
            result,
            gestalt.Response(
                status=HTTPStatus.GATEWAY_TIMEOUT,
                body={"error": "BigQuery did not respond in time"},
            ),
        )

    def test_reports_an_unreachable_google_as_bad_gateway(self) -> None:
        result, _ = self.call(requests.ConnectionError())

        self.assertEqual(
            result,
            gestalt.Response(
                status=HTTPStatus.BAD_GATEWAY,
                body={"error": "Could not reach BigQuery"},
            ),
        )


def json_response(status: HTTPStatus, body: Mapping[str, Any]) -> requests.Response:
    return mock.Mock(
        spec=requests.Response,
        status_code=status.value,
        ok=status < HTTPStatus.BAD_REQUEST,
        text=json.dumps(body),
        request=requests.Request(
            "GET",
            "https://bigquery.googleapis.com/bigquery/v2/projects/serviceone/queries/job_123",
        ).prepare(),
        headers={"Content-Type": "application/json"},
        json=mock.Mock(return_value=dict(body)),
    )


class FakeIterator:
    def __init__(
        self, rows: list[dict[str, object]], schema: list[SchemaField], total_rows: int
    ) -> None:
        self._rows = rows
        self.schema = schema
        self.total_rows = total_rows

    def __iter__(self):
        return iter([FakeRow(row) for row in self._rows])


class FakeRow:
    def __init__(self, values: dict[str, object]) -> None:
        self._values = values

    def items(self):
        return self._values.items()


if __name__ == "__main__":
    unittest.main()
