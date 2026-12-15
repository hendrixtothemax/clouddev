import io
import json
import logging
from pathlib import Path
import tempfile
import unittest

from botocore.exceptions import ClientError

from consumer import (
    RequestReader,
    WidgetRequest,
    build_dynamodb_update,
    configure_logging,
    format_outcomes,
    handle_create_request,
    handle_delete_request,
    handle_update_request,
    merge_widget_update,
    process_request,
    run_consumer_loop,
    widget_as_json_dict,
    widget_s3_key,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_REQUESTS = PROJECT_ROOT / "sample-requests" / "sample-requests"
EMPTY_SAMPLE = "1612306374392"
INVALID_TYPE_SAMPLE = "1612306375135"
MISSING_OWNER_SAMPLE = "1612306375892"
INVALID_SAMPLE_NAMES = {
    EMPTY_SAMPLE,
    INVALID_TYPE_SAMPLE,
    MISSING_OWNER_SAMPLE,
}


class WidgetRequestParsingTests(unittest.TestCase):
    def test_local_sample_requests_parse(self) -> None:
        sample_paths = sorted(
            path
            for path in SAMPLE_REQUESTS.iterdir()
            if path.is_file()
            and not path.name.startswith((".", "__"))
            and path.name not in INVALID_SAMPLE_NAMES
        )
        self.assertTrue(sample_paths, f"No samples found in {SAMPLE_REQUESTS}")

        for path in sample_paths:
            with self.subTest(sample=path.name):
                data = json.loads(path.read_text(encoding="utf-8"))
                request = WidgetRequest.from_dict(data)

                self.assertIn(request.request_type, {"create", "update", "delete"})
                self.assertTrue(request.request_id)
                self.assertTrue(request.widget_id)
                self.assertTrue(request.owner)
                self.assertEqual(
                    len(request.other_attributes or []),
                    len(data.get("otherAttributes", [])),
                )

    def test_invalid_local_samples_are_rejected(self) -> None:
        empty_sample = SAMPLE_REQUESTS / EMPTY_SAMPLE
        with self.subTest(sample=EMPTY_SAMPLE):
            with self.assertRaises(json.JSONDecodeError):
                json.loads(empty_sample.read_text(encoding="utf-8"))

        invalid_type = json.loads(
            (SAMPLE_REQUESTS / INVALID_TYPE_SAMPLE).read_text(encoding="utf-8")
        )
        with self.subTest(sample=INVALID_TYPE_SAMPLE):
            with self.assertRaisesRegex(ValueError, "Unsupported request type"):
                WidgetRequest.from_dict(invalid_type)

        missing_owner = json.loads(
            (SAMPLE_REQUESTS / MISSING_OWNER_SAMPLE).read_text(encoding="utf-8")
        )
        with self.subTest(sample=MISSING_OWNER_SAMPLE):
            with self.assertRaises(KeyError):
                WidgetRequest.from_dict(missing_owner)

    def test_parse_optional_fields_and_attributes(self) -> None:
        request = WidgetRequest.from_dict(
            {
                "type": "CREATE",
                "requestId": "request-1",
                "widgetId": "widget-1",
                "owner": "Mary Matthews",
                "label": "sample",
                "description": "description",
                "otherAttributes": [{"name": "width-unit", "value": "cm"}],
            }
        )

        self.assertEqual(request.request_type, "create")
        self.assertEqual(request.label, "sample")
        self.assertEqual(request.description, "description")
        self.assertEqual(request.other_attributes[0].name, "width-unit")
        self.assertEqual(request.other_attributes[0].value, "cm")

    def test_missing_optional_fields_default_to_none(self) -> None:
        request = WidgetRequest.from_dict(
            {
                "type": "create",
                "requestId": "request-1",
                "widgetId": "widget-1",
                "owner": "Mary Matthews",
            }
        )

        self.assertIsNone(request.label)
        self.assertIsNone(request.description)
        self.assertIsNone(request.other_attributes)

    def test_unsupported_request_type_raises_value_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unsupported request type"):
            WidgetRequest.from_dict(
                {
                    "type": "archive",
                    "requestId": "request-1",
                    "widgetId": "widget-1",
                    "owner": "Mary Matthews",
                }
            )

    def test_missing_required_field_raises_key_error(self) -> None:
        with self.assertRaises(KeyError):
            WidgetRequest.from_dict(
                {
                    "type": "create",
                    "requestId": "request-1",
                    "owner": "Mary Matthews",
                }
            )


class WidgetSerializationTests(unittest.TestCase):
    def test_serializes_widget_fields_without_request_metadata(self) -> None:
        sample_path = next(
            path
            for path in sorted(SAMPLE_REQUESTS.iterdir())
            if path.is_file()
            and not path.name.startswith((".", "__"))
            and path.name not in INVALID_SAMPLE_NAMES
        )
        request = WidgetRequest.from_dict(
            json.loads(sample_path.read_text(encoding="utf-8"))
        )

        widget = widget_as_json_dict(request)

        self.assertEqual(widget["widgetId"], request.widget_id)
        self.assertEqual(widget["owner"], request.owner)
        self.assertNotIn("requestId", widget)
        self.assertNotIn("type", widget)
        if request.label is not None:
            self.assertEqual(widget["label"], request.label)
        if request.description is not None:
            self.assertEqual(widget["description"], request.description)
        if request.other_attributes:
            self.assertEqual(
                widget["otherAttributes"],
                [
                    {"name": attribute.name, "value": attribute.value}
                    for attribute in request.other_attributes
                ],
            )


class CreateRequestValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.request = WidgetRequest.from_dict(
            {
                "type": "create",
                "requestId": "request-1",
                "widgetId": "widget-1",
                "owner": "Mary Matthews",
            }
        )

    def test_missing_storage_destination_raises_value_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "No widget storage destination"):
            handle_create_request(self.request)

    def test_s3_destination_without_client_raises_value_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "S3 client is required"):
            handle_create_request(self.request, widget_bucket="test-bucket")


def make_update(**fields) -> WidgetRequest:
    data = {
        "type": "update",
        "requestId": "update-1",
        "widgetId": "widget-1",
        "owner": "Mary Matthews",
    }
    data.update(fields)
    return WidgetRequest.from_dict(data)


def make_delete(**fields) -> WidgetRequest:
    data = {
        "type": "delete",
        "requestId": "delete-1",
        "widgetId": "widget-1",
        "owner": "Mary Matthews",
    }
    data.update(fields)
    return WidgetRequest.from_dict(data)


def make_create(**fields) -> WidgetRequest:
    data = {
        "type": "create",
        "requestId": "create-1",
        "widgetId": "widget-1",
        "owner": "Mary Matthews",
        "label": "a label",
    }
    data.update(fields)
    return WidgetRequest.from_dict(data)


def client_error(code: str, operation: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


class FakeBody:
    def __init__(self, data: bytes) -> None:
        self.data = data

    def read(self) -> bytes:
        return self.data

    def close(self) -> None:
        pass


class FakeS3:
    """Stores objects in a dict, and behaves like S3 for missing keys:
    get_object raises NoSuchKey, head_object raises 404, and delete_object
    succeeds either way."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.deleted: list[tuple[str, str]] = []

    def put_object(self, Bucket, Key, Body, ContentType=None) -> None:
        self.objects[(Bucket, Key)] = Body.encode() if isinstance(Body, str) else Body

    def get_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise client_error("NoSuchKey", "GetObject")
        return {"Body": FakeBody(self.objects[(Bucket, Key)])}

    def head_object(self, Bucket, Key) -> dict:
        if (Bucket, Key) not in self.objects:
            raise client_error("404", "HeadObject")
        return {"ContentLength": len(self.objects[(Bucket, Key)])}

    def delete_object(self, Bucket, Key) -> None:
        self.deleted.append((Bucket, Key))
        self.objects.pop((Bucket, Key), None)

    def stored(self, bucket: str, key: str) -> dict:
        return json.loads(self.objects[(bucket, key)])


class FakeTable:
    """Records update_item and delete_item calls; can pretend the widget
    does not exist."""

    def __init__(self, widget_exists: bool = True) -> None:
        self.widget_exists = widget_exists
        self.calls: list[dict] = []
        self.delete_calls: list[dict] = []

    def update_item(self, **kwargs) -> None:
        self.calls.append(kwargs)
        if not self.widget_exists:
            raise client_error("ConditionalCheckFailedException", "UpdateItem")

    def delete_item(self, **kwargs) -> None:
        self.delete_calls.append(kwargs)
        if not self.widget_exists:
            raise client_error("ConditionalCheckFailedException", "DeleteItem")


class MergeWidgetUpdateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.widget = {
            "widgetId": "widget-1",
            "owner": "Mary Matthews",
            "label": "old label",
            "description": "old description",
            "otherAttributes": [
                {"name": "color", "value": "blue"},
                {"name": "size", "value": "10"},
            ],
        }

    def test_replaces_label_and_description(self) -> None:
        updated = merge_widget_update(
            self.widget, make_update(label="new", description="newer")
        )
        self.assertEqual(updated["label"], "new")
        self.assertEqual(updated["description"], "newer")

    def test_leaves_fields_missing_from_request_unchanged(self) -> None:
        updated = merge_widget_update(self.widget, make_update())
        self.assertEqual(updated["label"], "old label")
        self.assertEqual(updated["description"], "old description")
        self.assertEqual(updated["otherAttributes"], self.widget["otherAttributes"])

    def test_adds_replaces_and_removes_attributes(self) -> None:
        request = make_update(
            otherAttributes=[
                {"name": "color", "value": "red"},
                {"name": "size", "value": ""},
                {"name": "vendor", "value": "ACME"},
            ]
        )
        updated = merge_widget_update(self.widget, request)
        self.assertEqual(
            updated["otherAttributes"],
            [
                {"name": "color", "value": "red"},
                {"name": "vendor", "value": "ACME"},
            ],
        )

    def test_removing_last_attribute_drops_the_list(self) -> None:
        widget = {**self.widget, "otherAttributes": [{"name": "color", "value": "blue"}]}
        request = make_update(otherAttributes=[{"name": "color", "value": ""}])
        self.assertNotIn("otherAttributes", merge_widget_update(widget, request))

    def test_does_not_modify_the_original(self) -> None:
        original = json.dumps(self.widget, sort_keys=True)
        merge_widget_update(self.widget, make_update(label="new"))
        self.assertEqual(json.dumps(self.widget, sort_keys=True), original)


class BuildDynamoDbUpdateTests(unittest.TestCase):
    def resolve(self, args: dict) -> tuple[dict, list[str]]:
        """Turn the placeholder expression back into {name: value} and removals."""
        names = args["ExpressionAttributeNames"]
        values = args["ExpressionAttributeValues"]
        expression = args["UpdateExpression"]
        set_part, _, remove_part = expression.partition(" REMOVE ")
        sets = {}
        for assignment in set_part.removeprefix("SET ").split(", "):
            name, value = assignment.split(" = ")
            sets[names[name]] = values[value]
        removals = [names[n] for n in remove_part.split(", ")] if remove_part else []
        return sets, removals

    def test_sets_fields_and_attributes(self) -> None:
        args = build_dynamodb_update(
            make_update(
                label="new",
                otherAttributes=[{"name": "width-unit", "value": "cm"}],
            )
        )
        sets, removals = self.resolve(args)
        self.assertEqual(
            sets, {"owner": "Mary Matthews", "label": "new", "width-unit": "cm"}
        )
        self.assertEqual(removals, [])

    def test_empty_attribute_value_is_removed(self) -> None:
        args = build_dynamodb_update(
            make_update(otherAttributes=[{"name": "color", "value": ""}])
        )
        sets, removals = self.resolve(args)
        self.assertNotIn("color", sets)
        self.assertEqual(removals, ["color"])

    def test_requires_widget_to_exist(self) -> None:
        args = build_dynamodb_update(make_update())
        self.assertEqual(args["ConditionExpression"], "attribute_exists(#id)")
        self.assertEqual(args["ExpressionAttributeNames"]["#id"], "id")

    def test_key_attributes_are_never_changed(self) -> None:
        args = build_dynamodb_update(
            make_update(
                otherAttributes=[
                    {"name": "id", "value": "hijack"},
                    {"name": "widget_id", "value": ""},
                ]
            )
        )
        sets, removals = self.resolve(args)
        self.assertNotIn("id", sets)
        self.assertNotIn("widget_id", removals)


class HandleUpdateRequestTests(unittest.TestCase):
    def test_s3_update_merges_into_stored_widget(self) -> None:
        s3 = FakeS3()
        create = WidgetRequest.from_dict(
            {
                "type": "create",
                "requestId": "create-1",
                "widgetId": "widget-1",
                "owner": "Mary Matthews",
                "label": "old",
                "otherAttributes": [{"name": "color", "value": "blue"}],
            }
        )
        handle_create_request(create, widget_s3_client=s3, widget_bucket="b")

        updated = handle_update_request(
            make_update(
                label="new",
                otherAttributes=[{"name": "size", "value": "5"}],
            ),
            widget_s3_client=s3,
            widget_bucket="b",
        )

        self.assertTrue(updated)
        stored = s3.stored("b", widget_s3_key(create))
        self.assertEqual(stored["label"], "new")
        self.assertEqual(
            stored["otherAttributes"],
            [{"name": "color", "value": "blue"}, {"name": "size", "value": "5"}],
        )

    def test_s3_update_of_missing_widget_returns_false(self) -> None:
        s3 = FakeS3()
        with self.assertLogs(level="WARNING") as logs:
            updated = handle_update_request(
                make_update(label="new"), widget_s3_client=s3, widget_bucket="b"
            )
        self.assertFalse(updated)
        self.assertEqual(s3.objects, {})  # nothing was created
        self.assertIn("Update failed", logs.output[0])

    def test_dynamodb_update_uses_widget_id_as_key(self) -> None:
        table = FakeTable()
        self.assertTrue(handle_update_request(make_update(), dynamodb_table=table))
        self.assertEqual(table.calls[0]["Key"], {"id": "widget-1"})

    def test_dynamodb_update_of_missing_widget_returns_false(self) -> None:
        table = FakeTable(widget_exists=False)
        with self.assertLogs(level="WARNING") as logs:
            updated = handle_update_request(make_update(), dynamodb_table=table)
        self.assertFalse(updated)
        self.assertIn("Update failed", logs.output[0])

    def test_other_dynamodb_errors_are_raised(self) -> None:
        class BrokenTable:
            def update_item(self, **kwargs):
                raise client_error("ProvisionedThroughputExceededException", "UpdateItem")

        with self.assertRaises(ClientError):
            handle_update_request(make_update(), dynamodb_table=BrokenTable())

    def test_missing_storage_destination_raises_value_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "No widget storage destination"):
            handle_update_request(make_update())


class HandleDeleteRequestTests(unittest.TestCase):
    def test_s3_delete_removes_stored_widget(self) -> None:
        s3 = FakeS3()
        create = make_create()
        handle_create_request(create, widget_s3_client=s3, widget_bucket="b")
        key = widget_s3_key(create)

        with self.assertLogs("consumer.widgets", level="INFO") as logs:
            deleted = handle_delete_request(
                make_delete(), widget_s3_client=s3, widget_bucket="b"
            )

        self.assertTrue(deleted)
        self.assertEqual(s3.objects, {})
        self.assertEqual(s3.deleted, [("b", key)])
        self.assertIn(f"Deleted widget in S3: s3://b/{key}", logs.output[0])

    def test_s3_delete_only_removes_that_widget(self) -> None:
        s3 = FakeS3()
        handle_create_request(make_create(), widget_s3_client=s3, widget_bucket="b")
        other = make_create(requestId="create-2", widgetId="widget-2")
        handle_create_request(other, widget_s3_client=s3, widget_bucket="b")

        handle_delete_request(make_delete(), widget_s3_client=s3, widget_bucket="b")

        self.assertEqual(list(s3.objects), [("b", widget_s3_key(other))])

    def test_s3_delete_uses_the_owner_in_the_key(self) -> None:
        s3 = FakeS3()
        handle_create_request(make_create(), widget_s3_client=s3, widget_bucket="b")

        # Same widget ID, different owner -> different key -> not found.
        with self.assertLogs(level="WARNING"):
            deleted = handle_delete_request(
                make_delete(owner="Someone Else"),
                widget_s3_client=s3, widget_bucket="b",
            )

        self.assertFalse(deleted)
        self.assertEqual(len(s3.objects), 1)

    def test_s3_delete_of_missing_widget_returns_false(self) -> None:
        s3 = FakeS3()
        with self.assertLogs(level="WARNING") as logs:
            deleted = handle_delete_request(
                make_delete(), widget_s3_client=s3, widget_bucket="b"
            )
        self.assertFalse(deleted)
        self.assertEqual(s3.deleted, [])  # delete_object was never called
        self.assertIn("Delete failed", logs.output[0])
        self.assertIn("widget-1", logs.output[0])

    def test_s3_delete_twice_returns_false_the_second_time(self) -> None:
        s3 = FakeS3()
        handle_create_request(make_create(), widget_s3_client=s3, widget_bucket="b")

        first = handle_delete_request(
            make_delete(), widget_s3_client=s3, widget_bucket="b"
        )
        with self.assertLogs(level="WARNING"):
            second = handle_delete_request(
                make_delete(requestId="delete-2"),
                widget_s3_client=s3, widget_bucket="b",
            )

        self.assertTrue(first)
        self.assertFalse(second)

    def test_other_s3_errors_are_raised(self) -> None:
        class BrokenS3(FakeS3):
            def head_object(self, Bucket, Key):
                raise client_error("AccessDenied", "HeadObject")

        s3 = BrokenS3()
        with self.assertRaises(ClientError):
            handle_delete_request(
                make_delete(), widget_s3_client=s3, widget_bucket="b"
            )
        self.assertEqual(s3.deleted, [])

    def test_s3_destination_without_client_raises_value_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "S3 client is required"):
            handle_delete_request(make_delete(), widget_bucket="b")

    def test_dynamodb_delete_uses_widget_id_as_key(self) -> None:
        table = FakeTable()
        with self.assertLogs("consumer.widgets", level="INFO") as logs:
            deleted = handle_delete_request(make_delete(), dynamodb_table=table)

        self.assertTrue(deleted)
        self.assertEqual(len(table.delete_calls), 1)
        self.assertEqual(table.delete_calls[0]["Key"], {"id": "widget-1"})
        self.assertIn("Deleted widget in DynamoDB: widget-1", logs.output[0])

    def test_dynamodb_delete_requires_widget_to_exist(self) -> None:
        table = FakeTable()
        handle_delete_request(make_delete(), dynamodb_table=table)

        call = table.delete_calls[0]
        self.assertEqual(call["ConditionExpression"], "attribute_exists(#id)")
        self.assertEqual(call["ExpressionAttributeNames"], {"#id": "id"})

    def test_dynamodb_delete_of_missing_widget_returns_false(self) -> None:
        table = FakeTable(widget_exists=False)
        with self.assertLogs(level="WARNING") as logs:
            deleted = handle_delete_request(make_delete(), dynamodb_table=table)
        self.assertFalse(deleted)
        self.assertIn("Delete failed", logs.output[0])

    def test_other_dynamodb_errors_are_raised(self) -> None:
        class BrokenTable:
            def delete_item(self, **kwargs):
                raise client_error(
                    "ProvisionedThroughputExceededException", "DeleteItem"
                )

        with self.assertRaises(ClientError):
            handle_delete_request(make_delete(), dynamodb_table=BrokenTable())

    def test_missing_storage_destination_raises_value_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "No widget storage destination"):
            handle_delete_request(make_delete())


class ProcessDeleteRequestTests(unittest.TestCase):
    def test_delete_of_existing_widget_is_deleted(self) -> None:
        table = FakeTable()
        self.assertEqual(
            process_request(make_delete(), dynamodb_table=table), "deleted"
        )

    def test_delete_of_missing_widget_is_delete_failed(self) -> None:
        table = FakeTable(widget_exists=False)
        with self.assertLogs(level="WARNING"):
            outcome = process_request(make_delete(), dynamodb_table=table)
        self.assertEqual(outcome, "delete failed")

    def test_create_then_delete_in_s3_leaves_nothing(self) -> None:
        s3 = FakeS3()
        storage = {"widget_s3_client": s3, "widget_bucket": "b"}

        self.assertEqual(process_request(make_create(), **storage), "created")
        self.assertEqual(process_request(make_delete(), **storage), "deleted")
        self.assertEqual(s3.objects, {})


class ConfigureLoggingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.consumer_log = logging.getLogger("consumer")
        self.saved = (self.consumer_log.level, list(self.consumer_log.handlers))
        self.tmp = tempfile.TemporaryDirectory()
        self.log_file = str(Path(self.tmp.name) / "consumer.log")
        self.stream = io.StringIO()

    def tearDown(self) -> None:
        for handler in list(self.consumer_log.handlers):
            self.consumer_log.removeHandler(handler)
            handler.close()
        level, handlers = self.saved
        self.consumer_log.setLevel(level)
        for handler in handlers:
            self.consumer_log.addHandler(handler)
        logging.getLogger("botocore").setLevel(logging.NOTSET)
        self.tmp.cleanup()

    def test_terminal_gets_info_and_file_gets_debug(self) -> None:
        configure_logging(self.log_file, logging.INFO, stream=self.stream)
        child = logging.getLogger("consumer.sqs")
        child.info("visible everywhere")
        child.debug("file only")

        terminal = self.stream.getvalue()
        file_text = Path(self.log_file).read_text(encoding="utf-8")
        self.assertIn("visible everywhere", terminal)
        self.assertNotIn("file only", terminal)
        self.assertIn("visible everywhere", file_text)
        self.assertIn("file only", file_text)

    def test_line_format_shows_thread_level_and_logger(self) -> None:
        configure_logging(None, logging.INFO, stream=self.stream)
        logging.getLogger("consumer.widgets").error("boom")
        self.assertRegex(
            self.stream.getvalue(),
            r"\[MainThread\] ERROR consumer\.widgets - boom",
        )

    def test_calling_twice_does_not_duplicate_lines(self) -> None:
        configure_logging(None, logging.INFO, stream=self.stream)
        configure_logging(None, logging.INFO, stream=self.stream)
        logging.getLogger("consumer").info("once")
        self.assertEqual(self.stream.getvalue().count("once"), 1)

    def test_aws_sdk_logging_is_quieted(self) -> None:
        configure_logging(None, logging.INFO, stream=self.stream)
        self.assertEqual(
            logging.getLogger("botocore").getEffectiveLevel(), logging.WARNING
        )


class FakeReader(RequestReader):
    """Hands out a fixed list of requests and records which were deleted."""

    def __init__(self, requests: list[WidgetRequest]) -> None:
        self.requests = list(requests)
        self.deleted: list[str] = []

    def get_next_request(self):
        return self.requests.pop(0) if self.requests else None

    def delete_request(self, request) -> None:
        self.deleted.append(request.request_id)


class ConsumerLoopTests(unittest.TestCase):
    def make(self, request_type: str, n: int) -> WidgetRequest:
        return WidgetRequest.from_dict(
            {
                "type": request_type,
                "requestId": f"{request_type}-{n}",
                "widgetId": f"widget-{n}",
                "owner": "Mary Matthews",
            }
        )

    def test_counts_outcomes_and_deletes_every_request(self) -> None:
        s3 = FakeS3()
        reader = FakeReader(
            [
                self.make("create", 1),
                self.make("update", 1),  # widget-1 exists -> updated
                self.make("update", 2),  # widget-2 missing -> update failed
                self.make("delete", 1),  # widget-1 exists -> deleted
                self.make("delete", 3),  # widget-3 missing -> delete failed
            ]
        )
        with self.assertLogs("consumer", level="INFO") as logs:
            handled = run_consumer_loop(
                reader,
                widget_s3_client=s3,
                widget_bucket="b",
                max_runtime_seconds=0.2,
                idle_sleep_seconds=0.01,
            )

        self.assertEqual(handled, 5)
        self.assertEqual(
            reader.deleted,
            ["create-1", "update-1", "update-2", "delete-1", "delete-3"],
        )
        self.assertEqual(s3.objects, {})  # widget-1 was deleted
        final = [line for line in logs.output if "Final totals" in line]
        self.assertEqual(len(final), 1)
        self.assertIn(
            "5 processed (created 1, updated 1, update failed 1, "
            "deleted 1, delete failed 1)",
            final[0],
        )

    def test_processing_error_is_logged_and_request_still_deleted(self) -> None:
        reader = FakeReader([self.make("create", 1)])
        with self.assertLogs("consumer", level="ERROR") as logs:
            handled = run_consumer_loop(  # no storage -> ValueError
                reader, max_runtime_seconds=0.1, idle_sleep_seconds=0.01
            )
        self.assertEqual(handled, 0)
        self.assertEqual(reader.deleted, ["create-1"])
        self.assertIn("Failed to process request create-1", logs.output[0])

    def test_format_outcomes(self) -> None:
        from collections import Counter

        self.assertEqual(format_outcomes(Counter()), "0 processed")
        self.assertEqual(
            format_outcomes(Counter({"updated": 2, "created": 3})),
            "5 processed (created 3, updated 2)",
        )


if __name__ == "__main__":
    unittest.main()
