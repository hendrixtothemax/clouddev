from aws_lambda_powertools.utilities.data_classes import (
    APIGatewayProxyEventV2,
    event_source,
)
from aws_lambda_powertools.utilities.typing import LambdaContext

import logging
from http import HTTPStatus

import boto3

logger = logging.getLogger("widget_request_handler")
sqs = boto3.client("sqs")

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

def post_widget_request(event, context, req_type: str) -> BasicResponse:
    return BasicResponse(status_code=HTTPStatus.NOT_IMPLEMENTED)

def update_widget_request(event, context, req_type: str) -> BasicResponse:
    return BasicResponse(status_code=HTTPStatus.NOT_IMPLEMENTED)

def delete_widget_request(event, context, req_type: str) -> BasicResponse:
    return BasicResponse(status_code=HTTPStatus.NOT_IMPLEMENTED)

def widget_request_handler(event, context) -> BasicResponse:
    response = BasicResponse(status_code=HTTPStatus.FORBIDDEN)

    method = event.http_method
    path = event.path
    path_parameters = event.path_parameters
    body = event.json_body

    if method == "POST" and path == "/widget":
            req_type = body.get("type")
            if isinstance(req_type, str) and req_type in VALID_TYPES:
                if req_type == "update":
                    response = update_widget_request(event, context, req_type.lower().strip())
                elif req_type == "create":
                    response = post_widget_request(event, context, req_type.lower().strip())
                elif req_type == "delete":
                    response = delete_widget_request(event, context, req_type.lower().strip())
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