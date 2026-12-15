"""Offline unit tests for the widget-request-handler Lambda function.

These tests check the API contract in README.md ("Widget Request API"):
one endpoint, /widget, where POST creates, PUT updates and DELETE deletes.
The handler sets the request "type" from the method, generates a new
"requestId" (a UUID) for every request and a new "widgetId" (a UUID) for
every POST, and rejects a body that brings its own copy of those. PUT and
DELETE name an existing widget, so the client sends widgetId for them.
A 202 returns the requestId, the widgetId and the SQS messageId.

They call lambda_handler with API Gateway REST (v1) proxy events and swap
the module's SQS client for a fake, so they never call AWS.
"""

import copy
import json
import os
from pathlib import Path
import sys
import unittest
from unittest import mock
import uuid

from botocore.exceptions import ClientError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAMBDA_DIR = PROJECT_ROOT / "lambda"
SAMPLE_DIR = PROJECT_ROOT / "sample-requests" / "sample-requests"
QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/test-requests"

# The HTTP method for each request type, as in README.md.
METHOD_FOR_TYPE = {"create": "POST", "update": "PUT", "delete": "DELETE"}

# Fields the handler sets, by request type; clients may not send them.
SERVER_FIELDS = {
    "create": ("type", "requestId", "widgetId"),
    "update": ("type", "requestId"),
    "delete": ("type", "requestId"),
}

# Fields the client must send, by request type.
CLIENT_REQUIRED = {
    "create": ("owner",),
    "update": ("widgetId", "owner"),
    "delete": ("widgetId", "owner"),
}

# Sample requests that are broken on purpose and must get a 400.
BAD_SAMPLES = {
    "1612306374392": "empty file",
    "1612306375892": "create with no owner",
}

# "lambda" is a Python keyword, so the folder can't be imported as a
# package. Put it on the path and import the module by its own name.
sys.path.insert(0, str(LAMBDA_DIR))

# The module creates its boto3 client at import time, which needs a region.
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

import widget_request_handler as handler  # noqa: E402

from consumer import WidgetRequest  # noqa: E402


class FakeSqsClient:
    """Records send_message calls instead of talking to SQS."""

    def __init__(self, error: Exception | None = None) -> None:
        self.sent: list[dict] = []
        self.error = error

    def send_message(self, **kwargs) -> dict:
        if self.error is not None:
            raise self.error
        self.sent.append(kwargs)
        return {"MessageId": f"message-{len(self.sent)}"}


def client_body(data: dict, request_type: str) -> dict:
    """Remove the fields the handler sets for this request type, leaving
    what a client sends."""
    server_set = SERVER_FIELDS[request_type]
    return {k: v for k, v in data.items() if k not in server_set}


def load_sample(request_type: str) -> dict:
    """Return the first sample request of a type, as a client would send
    it: without the fields the handler sets (see SERVER_FIELDS)."""
    for path in sorted(SAMPLE_DIR.iterdir()):
        try:
            data = json.loads(path.read_text())
        except json.JSONDecodeError:
            continue
        if data.get("type") == request_type and path.name not in BAD_SAMPLES:
            return client_body(data, request_type)
    raise LookupError(f"No sample request with type {request_type!r}")


def make_event(
    body: str | dict | list | None,
    method: str = "POST",
    path: str = "/widget",
) -> dict:
    """Build an API Gateway REST API (v1) proxy integration event."""
    if body is not None and not isinstance(body, str):
        body = json.dumps(body)
    return {
        "resource": path,
        "path": path,
        "httpMethod": method,
        "headers": {"Content-Type": "application/json"},
        "multiValueHeaders": {"Content-Type": ["application/json"]},
        "queryStringParameters": None,
        "multiValueQueryStringParameters": None,
        "pathParameters": None,
        "stageVariables": None,
        "requestContext": {
            "resourcePath": path,
            "httpMethod": method,
            "path": f"/prod{path}",
            "stage": "prod",
            "requestId": "api-gateway-request-id",
        },
        "body": body,
        "isBase64Encoded": False,
    }


class HandlerTestCase(unittest.TestCase):
    """Patches in a fake SQS client and adds response helpers."""

    def setUp(self) -> None:
        self.sqs = FakeSqsClient()
        patcher = mock.patch.object(handler, "sqs", self.sqs)
        patcher.start()
        self.addCleanup(patcher.stop)
        # Patch the module's queue URL constant, if it has one, so tests
        # never point at the real queue.
        for name in ("SQS_QUEUE_URL", "REQUEST_QUEUE_URL"):
            if hasattr(handler, name):
                url_patcher = mock.patch.object(handler, name, QUEUE_URL)
                url_patcher.start()
                self.addCleanup(url_patcher.stop)

    def invoke(self, event: dict) -> dict:
        return handler.lambda_handler(event, None)

    def queued_bodies(self) -> list[dict]:
        return [json.loads(sent["MessageBody"]) for sent in self.sqs.sent]

    def assert_uuid(self, value) -> None:
        self.assertIsInstance(value, str)
        self.assertEqual(str(uuid.UUID(value)), value.lower())

    def assert_rejected(
        self, response: dict, status: int, message_part: str | None = None
    ) -> None:
        """Check an error response and that nothing went to the queue.

        The message is looked for in the raw body text, so this works
        whether or not the body is JSON (TestResponseShape checks that).
        """
        self.assertEqual(response["statusCode"], status, response.get("body"))
        if message_part is not None:
            self.assertIn(message_part, str(response.get("body")))
        self.assertEqual(self.sqs.sent, [])


class TestValidRequests(HandlerTestCase):
    """POST, PUT and DELETE are queued with the matching type."""

    def test_each_method_is_queued_with_its_type(self) -> None:
        for request_type, method in METHOD_FOR_TYPE.items():
            with self.subTest(method=method):
                self.sqs.sent.clear()
                body = load_sample(request_type)

                response = self.invoke(make_event(body, method=method))

                self.assertEqual(response["statusCode"], 202, response["body"])
                self.assertEqual(len(self.sqs.sent), 1)
                self.assertEqual(self.sqs.sent[0]["QueueUrl"], QUEUE_URL)
                queued = self.queued_bodies()[0]
                self.assertEqual(queued["type"], request_type)
                self.assertEqual(client_body(queued, request_type), body)

    def test_request_id_is_generated_for_each_request(self) -> None:
        for request_type, method in METHOD_FOR_TYPE.items():
            with self.subTest(method=method):
                self.sqs.sent.clear()

                self.invoke(
                    make_event(load_sample(request_type), method=method)
                )

                self.assert_uuid(self.queued_bodies()[0]["requestId"])

    def test_post_generates_widget_id(self) -> None:
        body = load_sample("create")
        self.assertNotIn("widgetId", body)
        for _ in range(5):
            self.invoke(make_event(body))

        ids = [queued["widgetId"] for queued in self.queued_bodies()]
        for widget_id in ids:
            self.assert_uuid(widget_id)
        self.assertEqual(len(set(ids)), 5)

    def test_put_and_delete_keep_the_client_widget_id(self) -> None:
        for request_type in ("update", "delete"):
            method = METHOD_FOR_TYPE[request_type]
            with self.subTest(method=method):
                self.sqs.sent.clear()
                body = load_sample(request_type)

                self.invoke(make_event(body, method=method))

                self.assertEqual(
                    self.queued_bodies()[0]["widgetId"], body["widgetId"]
                )

    def test_request_ids_are_unique(self) -> None:
        body = load_sample("create")
        for _ in range(5):
            self.invoke(make_event(body))

        ids = [queued["requestId"] for queued in self.queued_bodies()]
        self.assertEqual(len(set(ids)), 5)

    def test_response_returns_request_widget_and_message_ids(self) -> None:
        for request_type, method in METHOD_FOR_TYPE.items():
            with self.subTest(method=method):
                self.sqs.sent.clear()
                body = load_sample(request_type)

                response = self.invoke(make_event(body, method=method))

                result = json.loads(response["body"])
                queued = self.queued_bodies()[0]
                self.assertEqual(
                    set(result), {"requestId", "widgetId", "messageId"}
                )
                self.assertEqual(result["requestId"], queued["requestId"])
                self.assertEqual(result["widgetId"], queued["widgetId"])
                self.assertEqual(result["messageId"], "message-1")
                if request_type == "create":
                    self.assert_uuid(result["widgetId"])
                else:
                    self.assertEqual(result["widgetId"], body["widgetId"])

    def test_optional_fields_can_be_left_out(self) -> None:
        body = {
            key: load_sample("delete")[key] for key in ("widgetId", "owner")
        }

        response = self.invoke(make_event(body, method="DELETE"))

        self.assertEqual(response["statusCode"], 202, response["body"])
        self.assertEqual(client_body(self.queued_bodies()[0], "delete"), body)

    def test_queued_message_is_readable_by_consumer(self) -> None:
        for request_type, method in METHOD_FOR_TYPE.items():
            with self.subTest(method=method):
                self.sqs.sent.clear()
                body = load_sample(request_type)

                self.invoke(make_event(body, method=method))

                queued = self.queued_bodies()[0]
                parsed = WidgetRequest.from_dict(queued)
                self.assertEqual(parsed.request_type, request_type)
                self.assertEqual(parsed.request_id, queued["requestId"])
                self.assertEqual(parsed.widget_id, queued["widgetId"])

    def test_every_sample_request_gets_the_expected_status(self) -> None:
        """Send each sample with the method for its type, minus the
        fields the handler sets."""
        for path in sorted(SAMPLE_DIR.iterdir()):
            text = path.read_text()
            try:
                data = json.loads(text)
            except json.JSONDecodeError:
                data = None

            if isinstance(data, dict):
                method = METHOD_FOR_TYPE.get(data.get("type"))
                if method is None:
                    continue  # e.g. type "bad": there is no method for it
                body: str | dict = client_body(data, data["type"])
            else:
                method, body = "POST", text

            with self.subTest(sample=path.name, problem=BAD_SAMPLES.get(path.name)):
                self.sqs.sent.clear()
                valid = path.name not in BAD_SAMPLES

                response = self.invoke(make_event(body, method=method))

                self.assertEqual(
                    response["statusCode"], 202 if valid else 400,
                    response["body"],
                )
                self.assertEqual(len(self.sqs.sent), 1 if valid else 0)


class TestServerFieldsInBody(HandlerTestCase):
    """Clients may not send fields the handler sets: "type" and
    "requestId" on every method, and "widgetId" on POST."""

    def test_body_with_request_id_is_rejected(self) -> None:
        for request_type, method in METHOD_FOR_TYPE.items():
            for value in (str(uuid.uuid4()), "", None, 5):
                with self.subTest(method=method, requestId=value):
                    body = load_sample(request_type)
                    body["requestId"] = value

                    self.assert_rejected(
                        self.invoke(make_event(body, method=method)),
                        400, "requestId",
                    )

    def test_body_with_type_and_request_id_names_both(self) -> None:
        body = {"type": "create", "requestId": "r1", **load_sample("create")}

        response = self.invoke(make_event(body))

        self.assert_rejected(response, 400, "type")
        self.assertIn("requestId", json.loads(response["body"])["error"])

    def test_post_with_widget_id_is_rejected(self) -> None:
        for value in (str(uuid.uuid4()), "", None):
            with self.subTest(widgetId=value):
                body = load_sample("create")
                body["widgetId"] = value

                self.assert_rejected(
                    self.invoke(make_event(body)), 400, "widgetId"
                )

    def test_body_with_type_is_rejected(self) -> None:
        values = ("create", "update", "delete", "bad", "WidgetCreateRequest",
                  None, 5, "")
        for request_type, method in METHOD_FOR_TYPE.items():
            for value in values:
                with self.subTest(method=method, type=value):
                    body = load_sample(request_type)
                    body["type"] = value

                    self.assert_rejected(
                        self.invoke(make_event(body, method=method)),
                        400, "type",
                    )


class TestMalformedBody(HandlerTestCase):
    """Bodies that can't be read as a Widget Request get a 400."""

    def test_invalid_json(self) -> None:
        for method in METHOD_FOR_TYPE.values():
            with self.subTest(method=method):
                self.assert_rejected(
                    self.invoke(make_event("{not json", method=method)), 400
                )

    def test_missing_body(self) -> None:
        for method in METHOD_FOR_TYPE.values():
            with self.subTest(method=method):
                self.assert_rejected(
                    self.invoke(make_event(None, method=method)), 400
                )

    def test_empty_body(self) -> None:
        self.assert_rejected(self.invoke(make_event("")), 400)

    def test_body_is_not_a_json_object(self) -> None:
        for body in ("[]", '"create"', "42", "null"):
            with self.subTest(body=body):
                self.assert_rejected(self.invoke(make_event(body)), 400)


class TestFieldValidation(HandlerTestCase):
    """Required fields and field rules from the README are enforced."""

    REQUIRED = ("widgetId", "owner")

    def test_missing_required_field(self) -> None:
        for request_type, method in METHOD_FOR_TYPE.items():
            for field in CLIENT_REQUIRED[request_type]:
                with self.subTest(method=method, field=field):
                    body = load_sample(request_type)
                    del body[field]

                    self.assert_rejected(
                        self.invoke(make_event(body, method=method)),
                        400, field,
                    )

    def test_empty_required_field(self) -> None:
        # PUT, because on POST a widgetId is rejected as a server field.
        for field in self.REQUIRED:
            for value in ("", "   "):
                with self.subTest(field=field, value=value):
                    body = load_sample("update")
                    body[field] = value

                    self.assert_rejected(
                        self.invoke(make_event(body, method="PUT")),
                        400, field,
                    )

    def test_required_field_that_is_not_a_string(self) -> None:
        for field in self.REQUIRED:
            with self.subTest(field=field):
                body = load_sample("update")
                body[field] = 123

                self.assert_rejected(
                    self.invoke(make_event(body, method="PUT")), 400, field
                )

    def test_owner_must_be_letters_and_spaces(self) -> None:
        for owner in ("M4ry Matthews", "Mary_Matthews", "Mary-Matthews"):
            with self.subTest(owner=owner):
                body = load_sample("create")
                body["owner"] = owner

                self.assert_rejected(self.invoke(make_event(body)), 400)

    def test_label_and_description_must_be_strings(self) -> None:
        for field in ("label", "description"):
            with self.subTest(field=field):
                body = load_sample("create")
                body[field] = 42

                self.assert_rejected(self.invoke(make_event(body)), 400)

    def test_other_attributes_must_be_a_list(self) -> None:
        body = load_sample("create")
        body["otherAttributes"] = {"name": "color", "value": "red"}

        self.assert_rejected(self.invoke(make_event(body)), 400)

    def test_other_attribute_needs_string_name_and_value(self) -> None:
        bad_items = (
            {"name": "color"},
            {"value": "red"},
            {"name": "color", "value": 7},
            "color=red",
        )
        for item in bad_items:
            with self.subTest(item=item):
                body = load_sample("create")
                body["otherAttributes"] = [item]

                self.assert_rejected(self.invoke(make_event(body)), 400)


class TestRouting(HandlerTestCase):
    """Only POST, PUT and DELETE on /widget are served."""

    def test_other_methods_on_widget_return_405(self) -> None:
        for method in ("GET", "PATCH", "HEAD", "OPTIONS"):
            with self.subTest(method=method):
                event = make_event(load_sample("create"), method=method)

                self.assert_rejected(self.invoke(event), 405)

    def test_other_paths_return_404(self) -> None:
        for method in METHOD_FOR_TYPE.values():
            for path in ("/", "/widgets", "/widget/123"):
                with self.subTest(method=method, path=path):
                    event = make_event(
                        load_sample("create"), method=method, path=path
                    )

                    self.assert_rejected(self.invoke(event), 404)


class TestQueueFailure(HandlerTestCase):
    """An SQS error becomes a 500, not an unhandled exception."""

    def test_sqs_client_error_returns_500(self) -> None:
        error = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "denied"}},
            "SendMessage",
        )
        with mock.patch.object(handler, "sqs", FakeSqsClient(error=error)):
            response = self.invoke(
                make_event(load_sample("update"), method="PUT")
            )

        self.assertEqual(response["statusCode"], 500)


class TestResponseShape(HandlerTestCase):
    """Every response is a JSON API Gateway proxy response (README)."""

    def test_responses_are_json(self) -> None:
        events = {
            "accepted": make_event(load_sample("create")),
            "bad request": make_event("{not json"),
            "not found": make_event(load_sample("create"), path="/nope"),
            "method not allowed": make_event(
                load_sample("create"), method="GET"
            ),
        }
        for name, event in events.items():
            with self.subTest(case=name):
                response = self.invoke(event)

                self.assertIsInstance(response["statusCode"], int)
                self.assertEqual(
                    response.get("headers", {}).get("Content-Type"),
                    "application/json",
                )
                body = json.loads(response["body"])
                self.assertIsInstance(body, dict)
                if response["statusCode"] == 202:
                    self.assertIn("requestId", body)
                    self.assertIn("widgetId", body)
                    self.assertIn("messageId", body)
                else:
                    self.assertIn("error", body)

    def test_handler_does_not_change_the_event(self) -> None:
        event = make_event(load_sample("update"), method="PUT")
        original = copy.deepcopy(event)

        self.invoke(event)

        self.assertEqual(event, original)


class TestEventFixtures(unittest.TestCase):
    """The test events used here are valid REST (v1) proxy events.

    Uses aws-lambda-powertools, a development dependency only.
    """

    def test_make_event_is_a_valid_rest_event(self) -> None:
        try:
            from aws_lambda_powertools.utilities.data_classes import (
                APIGatewayProxyEvent,
            )
        except ImportError:
            self.skipTest("aws-lambda-powertools is not installed")

        body = load_sample("delete")
        event = APIGatewayProxyEvent(make_event(body, method="DELETE"))

        self.assertEqual(event.http_method, "DELETE")
        self.assertEqual(event.path, "/widget")
        self.assertEqual(event.json_body, body)


if __name__ == "__main__":
    unittest.main()
