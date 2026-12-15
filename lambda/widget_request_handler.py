from aws_lambda_powertools.utilities.data_classes import (
    APIGatewayProxyEventV2,
    event_source,
)
from aws_lambda_powertools.utilities.typing import LambdaContext

import logging
import json
from http import HTTPStatus

import boto3

logger = logging.getLogger("widget_request_handler")
sqs = boto3.client("sqs")
SQS_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/264671405801/cs5270-requests"

VALID_TYPES = [
    "create",
    "update",
    "delete"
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

def contains_valid_type(body: dict) -> bool:
    """
    Check if the request body contains a valid type.
    """
    req_type = body.get("type")
    return isinstance(req_type, str) and req_type in VALID_TYPES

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

def post_widget_request(event, context) -> BasicResponse:
    response = BasicResponse(status_code=HTTPStatus.BAD_REQUEST)

    body = event.json_body

    try:
        send_message_to_sqs(SQS_QUEUE_URL, body)
        response = BasicResponse(status_code=HTTPStatus.ACCEPTED)
    except Exception as e:
        response = BasicResponse(
            status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
            reason="Failed to process the request."
        )

    return response

def update_widget_request(event, context) -> BasicResponse:
    return BasicResponse(status_code=HTTPStatus.NOT_IMPLEMENTED)

def delete_widget_request(event, context) -> BasicResponse:
    return BasicResponse(status_code=HTTPStatus.NOT_IMPLEMENTED)

def widget_request_handler(event, context) -> BasicResponse:
    response = BasicResponse(status_code=HTTPStatus.FORBIDDEN)

    method = event.http_method
    path = event.path
    path_parameters = event.path_parameters
    body = event.json_body

    if method == "POST" and path == "/widget":
            req_type = body.get("type")
            if contains_valid_type(body):
                if req_type == "update":
                    response = update_widget_request(event, context)
                elif req_type == "create":
                    response = post_widget_request(event, context)
                elif req_type == "delete":
                    response = delete_widget_request(event, context)
                else:
                    response = BasicResponse(
                        status_code=HTTPStatus.BAD_REQUEST,
                        reason=f"""Unexpected Request, something went really wrong.
                        \nServer did not handle the request as expected.
                        \nInvalid type: {req_type}. Valid types are: {', '.join(VALID_TYPES)}"""
                    )
            else:
                response = BasicResponse(
                    status_code=HTTPStatus.BAD_REQUEST,
                    reason=f"Invalid type: {body.get('type')}. Valid types are: {', '.join(VALID_TYPES)}"
                )

    return response

@event_source(data_class=APIGatewayProxyEventV2)
def lambda_handler(event: APIGatewayProxyEventV2, context: LambdaContext) -> dict:

    response = widget_request_handler(event, context)

    return response.__to_dict__()