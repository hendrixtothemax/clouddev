import logging
import json
from http import HTTPStatus

import boto3

logger = logging.getLogger("widget_request_handler")
sqs = boto3.client("sqs")
SQS_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/264671405801/cs5270-requests"

WIDGET_PATH = "/widget"

# The HTTP method decides the request type. The handler adds "type" to the
# queued message from this map; clients may not send their own "type".
METHOD_TYPES = {
    "POST": "create",
    "PUT": "update",
    "DELETE": "delete",
}

# Fields every request needs, besides "type". consumer.py
# (WidgetRequest.from_dict) reads these for create, update and delete alike,
# so a request without them would be discarded by the consumer.
REQUIRED_FIELDS = [
    "requestId",
    "widgetId",
    "owner"
]

class BasicResponse:
    """
    BasicResponse is a simple class to represent an HTTP response with a status code and an optional reason.
    """
    def __init__(
        self,
        status_code: HTTPStatus,
        reason: str | None = None,
    ) -> None:
        self.status_code = status_code
        self.reason = (
            reason if reason is not None else status_code.phrase
        )

    def __to_dict__(self) -> dict:
        return {
            "statusCode": self.status_code.value,
            "body": self.reason,
        }

def send_message_to_sqs(queue_url: str, message_body: dict) -> None:
    """
    Send a message to the specified SQS queue.
    """
    try:
        response = sqs.send_message(
            QueueUrl=queue_url,
            MessageBody=json.dumps(message_body)
        )
        logger.info(f"Message sent to SQS: {response['MessageId']}")
    except Exception as e:
        logger.error(f"""==========START=============
                    \nFailed to send message to SQS:
                     \n============================
                     \nQueue URL: {queue_url}
                     \nMessage Body: {message_body}
                     \n============================
                     \n{e}
                     \n============END=============""")
        raise

def parse_body(raw_body: str | None) -> dict | None:
    """
    Decode the request body from an API Gateway REST (v1) event.

    Returns the body as a dict, or None if it is missing, is not valid
    JSON, or is JSON but not an object.
    """
    try:
        body = json.loads(raw_body or "")
    except (json.JSONDecodeError, TypeError):
        return None
    return body if isinstance(body, dict) else None

def missing_required_fields(body: dict) -> list[str]:
    """
    Return the required fields that are missing from the request body.

    A field counts as missing if it is absent, not a string, or an empty
    string. An empty list means the body has every required field.
    """
    return [
        field for field in REQUIRED_FIELDS
        if not isinstance(body.get(field), str) or not body[field].strip()
    ]

def queue_widget_request(body: dict) -> BasicResponse:
    """
    Check the required fields, then send the request to the SQS queue.

    Returns 400 if a required field is missing, 202 once the request is
    queued, or 500 if SQS could not be reached.
    """
    missing = missing_required_fields(body)
    if missing:
        logger.warning(
            f"Rejected {body.get('type')} request "
            f"{body.get('requestId')}: missing {', '.join(missing)}"
        )
        return BasicResponse(
            status_code=HTTPStatus.BAD_REQUEST,
            reason=f"Missing or empty required field(s): {', '.join(missing)}"
        )

    try:
        send_message_to_sqs(SQS_QUEUE_URL, body)
    except Exception:
        return BasicResponse(
            status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
            reason="Failed to process the request."
        )

    return BasicResponse(status_code=HTTPStatus.ACCEPTED)

def widget_request_handler(event, context) -> BasicResponse:
    """
    Route requests on /widget to queue_widget_request.

    The HTTP method decides the request type (see METHOD_TYPES): POST
    creates, PUT updates and DELETE deletes. The handler adds "type" to the
    body from the method, so a body that already has a "type" is rejected.
    """
    method = event.get("httpMethod")
    path = event.get("path")

    if path != WIDGET_PATH:
        logger.warning(f"Rejected {method} {path}: unknown path")
        return BasicResponse(status_code=HTTPStatus.NOT_FOUND)

    request_type = METHOD_TYPES.get(method)
    if request_type is None:
        logger.warning(f"Rejected {method} {path}: method not allowed")
        return BasicResponse(
            status_code=HTTPStatus.METHOD_NOT_ALLOWED,
            reason=f"Method {method} is not allowed. Use one of: {', '.join(METHOD_TYPES)}"
        )

    body = parse_body(event.get("body"))

    if body is None:
        logger.warning(f"Rejected {method} {path}: body is not a JSON object")
        return BasicResponse(
            status_code=HTTPStatus.BAD_REQUEST,
            reason="Request body must be a JSON object."
        )

    if "type" in body:
        logger.warning(
            f"Rejected {method} {path} request {body.get('requestId')}: "
            f"body contains 'type'"
        )
        return BasicResponse(
            status_code=HTTPStatus.BAD_REQUEST,
            reason="Do not send 'type' in the body. It is set from the HTTP method."
        )

    return queue_widget_request({"type": request_type, **body})

def lambda_handler(event, context) -> dict:

    response = widget_request_handler(event, context)

    return response.__to_dict__()