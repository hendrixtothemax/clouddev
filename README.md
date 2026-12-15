# CloudDev Readme

Goal: to hold the code for clouddev class and have a place to keep it all.

## Python install instructions:

From the project directory, make sure Python 3.11 or newer is installed:

```bash
python3 --version
```

Create and activate a virtual environment named `clouddev`:

```bash
python3 -m venv clouddev
source clouddev/bin/activate
```

With the environment active, install the project requirements:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

To leave the environment later, run:

```bash
deactivate
```

If `python3` points to a version older than 3.11, use your system’s Python 3.11+ command instead, such as `python3.11`.

## Widget Consumer

### Run the consumer

Run from the project directory with AWS credentials configured. Make sure the venv is activated. The consumer polls the request bucket until stopped; `--max-runtime` is in milliseconds and defaults to unlimited.

```bash
python consumer.py -rb usu-cs5270-umi-requests -dwt widgets -p clouddev
```

To store widgets in Bucket 3 instead:

```bash
python consumer.py -rb usu-cs5270-umi-requests -wb usu-cs5270-umi-dist -p clouddev
```

Use `-r REGION` to select another AWS region, or `-mrt MILLISECONDS` to stop after a set time.

To read requests from the SQS queue instead of S3 (use `-rq` or `-rb`, not both):

```bash
python consumer.py -rq https://sqs.us-east-1.amazonaws.com/<account-id>/cs5270-requests -dwt widgets -p clouddev
```

The consumer handles Create, Update and Delete requests. It deletes each message from the queue after processing it.

Logs go to the terminal (`-ll DEBUG|INFO|WARNING|ERROR`, default `INFO`), and `consumer.log` always records `DEBUG` and above.

### Run in Docker

Put your AWS credentials in `docker.env` (it's in `.gitignore`), one per line: `AWS_ACCESS_KEY_ID=...`, `AWS_SECRET_ACCESS_KEY=...`, `AWS_SESSION_TOKEN=...`. Then build and run from the project root.

#### Build the consumer image

Run the build from the project root, not from `docker/`. The Dockerfile copies `requirements.txt` and `consumer.py` from the project root, so the build context (the trailing `.`) has to be the root. `-f` points to the Dockerfile and `-t` tags the image:

```bash
docker build -f docker/consumer.dockerfile -t consumer:latest .
```

`.dockerignore` sends only `consumer.py` and `requirements.txt` to the build, so logs, tests and credentials never end up in the image. Rebuild after you change `consumer.py` or `requirements.txt`. Use `docker images` to check that the image was built.

#### Run the consumer container

```bash
docker run --rm --env-file docker.env consumer:latest
```

The image reads from the `cs5270-requests` queue and writes to the `widgets` table by default. To use other settings, add consumer arguments after the image name. `docker/producer.dockerfile` builds the producer in the same way.

## Widget Request API (HW8)

The `widget-request-api` (an API Gateway REST API) and the `widget-request-handler` Lambda function replace `producer.jar`. A client sends a Widget Request to the API, and the Lambda function validates it and puts it on the `cs5270-requests` queue. The consumer above processes it without any changes.

```
client --POST|PUT|DELETE /widget--> API Gateway (REST, proxy integration) --> widget-request-handler --> SQS request queue --> consumer
```

### Endpoint

There is one endpoint, `/widget`. The HTTP method says what to do with the widget:

| Method | Request type | Meaning |
|---|---|---|
| `POST /widget` | `create` | Create a new widget |
| `PUT /widget` | `update` | Update an existing widget |
| `DELETE /widget` | `delete` | Delete a widget |

All three methods send the Widget Request as a JSON body, including `DELETE`. The consumer needs `requestId`, `widgetId` and `owner` for every request, so a `DELETE` has to carry them too. API Gateway REST APIs pass a `DELETE` body through to the Lambda function, and Postman and curl can send one.

The API is a REST API rather than an HTTP API for two reasons: the API Gateway console's **Test** button only works for REST APIs, and the Lambda console's "API Gateway AWS Proxy" test template uses the same event format (v1).

### Request body

The body is a JSON Widget Request with the same fields as the files in `sample-requests/`. For example, the body of a `POST /widget`:

```json
{
  "requestId": "e80fab52-71a5-4a76-8c4d-11b66b83ca2a",
  "widgetId": "8123f304-f23f-440b-a6d3-80e979fa4cd6",
  "owner": "Mary Matthews",
  "label": "JWJYY",
  "description": "THBRNVNQPYAWNHGRGUKIO",
  "otherAttributes": [
    {"name": "width-unit", "value": "cm"},
    {"name": "rating", "value": "2.580677"}
  ]
}
```

| Field | Required | Rule |
|---|---|---|
| `requestId` | yes | non-empty string, set by the client |
| `widgetId` | yes | non-empty string |
| `owner` | yes | letters and spaces only (`[A-Za-z ]+`) |
| `type` | no | if present, must match the method (`create` for POST, `update` for PUT, `delete` for DELETE) |
| `label`, `description` | no | string |
| `otherAttributes` | no | list of `{"name": string, "value": string}` |

The Lambda function sets `type` in the queued message from the HTTP method, so the consumer always gets a `type` it accepts. A body whose `type` contradicts the method (for example `"type": "delete"` on a `POST`) is rejected rather than guessed at.

`type` uses the short names `create`, `update` and `delete`, not the `WidgetCreateRequest` names in `widgetRequest-schema.json`, because the consumer only accepts the short names (`consumer.py`, `WidgetRequest.from_dict`).

### Responses

Every response body from the Lambda function is JSON, with `Content-Type: application/json`.

| Case | Status | Body |
|---|---|---|
| Request queued | `202 Accepted` | `{"requestId": "...", "messageId": "..."}` |
| Body is missing or not a JSON object | `400 Bad Request` | `{"error": "request body must be a JSON object"}` |
| Body `type` doesn't match the method | `400 Bad Request` | `{"error": "type '<type>' does not match <METHOD>"}` |
| A required field is missing or invalid | `400 Bad Request` | `{"error": "<reason>"}` |
| `/widget` with another method (GET, PATCH, ...) | `405 Method Not Allowed` | `{"error": "..."}` |
| Any other path | `404 Not Found` | `{"error": "..."}` |
| Sending to SQS fails | `500 Internal Server Error` | `{"error": "could not queue request"}` |

A `202` means only that the request is on the queue. The Lambda function doesn't know when, or whether, the consumer processes it.

The API only defines `POST`, `PUT` and `DELETE` on `/widget`. API Gateway itself answers any other method or path with `403 {"message": "Missing Authentication Token"}`, so those requests never reach the Lambda function. The Lambda function's 404 and 405 responses are a fallback for events that reach it directly, such as test events in the Lambda console.

### Lambda function design

The handler only routes the request and builds the response. The HTTP method decides the request type. After that, create, update and delete requests are all checked and queued the same way, so one function handles all three. The helper functions can be tested without calling the handler or AWS:

| Function | Job |
|---|---|
| `lambda_handler(event, context)` | Entry point. Passes the event to `widget_request_handler` and turns the result into an API Gateway response |
| `widget_request_handler(event, context)` | Router. Returns 404 for a path other than `/widget` and 405 for a method not in `METHOD_TYPES`. Otherwise it parses the body, checks the `type`, sets `type` from the method, and calls `queue_widget_request` |
| `METHOD_TYPES` | Maps each method to its request type: `{"POST": "create", "PUT": "update", "DELETE": "delete"}` |
| `parse_body(raw_body)` | Decodes the event body. Returns the body as a dict, or `None` if it is missing, not JSON, or not a JSON object |
| `type_matches_method(body, request_type)` | Checks that the body has no `type`, or a `type` equal to the method's request type |
| `queue_widget_request(body)` | Checks the required fields, then sends the request to SQS. Returns 400 (missing field), 202 (queued) or 500 (SQS error) |
| `missing_required_fields(body)` | Returns the names of fields in `REQUIRED_FIELDS` (`requestId`, `widgetId`, `owner`) that are missing, not strings, or blank |
| `send_message_to_sqs(queue_url, message_body)` | Sends the request to SQS as JSON. Logs and re-raises the error if the send fails |
| `BasicResponse` | Holds a status code and reason, and builds the response dict |

All three types need the same fields because `consumer.py` (`WidgetRequest.from_dict`) reads `requestId`, `widgetId` and `owner` for every request. A request without them would be thrown away by the consumer.

Design choices:

- **The method decides the type, not the body.** The client can't send a `POST` that the consumer treats as a delete.
- **The SQS client is a module-level variable (`sqs`).** Unit tests replace it with a fake client, so they run without AWS.
- **The queue URL is hard-coded for now** in `SQS_QUEUE_URL` (the `cs5270-requests` queue). It could later come from an environment variable instead.
- **Logging.** Each request logs its method, `requestId`, `type` and outcome to CloudWatch. The log level has to be set in code because the Lambda runtime's default level is `WARNING`.
- **No Powertools at runtime.** The handler reads the raw event dict (`httpMethod`, `path`, `body`), so the deployment zip contains only `widget_request_handler.py`, and boto3 is already in the Lambda runtime. `aws-lambda-powertools` is a development dependency (`requirements-dev.txt`).
- **Permissions.** The Lambda execution role (`LabRole`) needs `sqs:SendMessage` on the request queue. API Gateway needs permission to invoke the Lambda function for each method on `/widget`.

### Deployed resources (us-east-1)

| Resource | Name / ID |
|---|---|
| Lambda function | `widget-request-handler` (Python 3.13, handler `widget_request_handler.lambda_handler`, role `LabRole`) |
| REST API | `widget-request-api` (`5hvnn4rzf8`), resource `/widget` |
| Stage | `prod`: `https://5hvnn4rzf8.execute-api.us-east-1.amazonaws.com/prod/widget` |

To deploy a code change, zip only the handler and update the function. The API only needs redeploying when the API itself changes:

```bash
cd lambda && zip -j /tmp/whr.zip widget_request_handler.py && \
aws lambda update-function-code --function-name widget-request-handler \
  --zip-file fileb:///tmp/whr.zip --profile clouddev
```

### Test events

The API Gateway test events used in the Lambda console (Step 3) are saved in `lambda/events/`: `create.json` (POST), `update.json` (PUT), `delete.json` (DELETE), `bad-json.json` and `type-mismatch.json`.

## Run tests

Offline tests use the local sample requests and do not call AWS:

```bash
python tests/run_unit_tests.py
```

Online tests use the `clouddev` AWS profile and the configured AWS region. They create and remove test widgets in Bucket 3 and DynamoDB. To test S3 request retrieval, provide an empty, dedicated request bucket:

```bash
AWS_PROFILE=clouddev RUN_AWS_TESTS=1 \
CONSUMER_TEST_REQUEST_BUCKET=your-empty-test-bucket \
python tests/run_unit_tests.py --suite online
```

`OK` means the selected tests passed. `skipped` means a test was disabled or its required test resource was not configured. Failures or errors need investigation. Test output is saved under `consumer-logs/unit-tests/YYYY-MM/` with an incrementing version in the filename.

The system test runs real consumers and producers against the SQS queue. It takes about 8 minutes and checks that every request was handled exactly once. Logs are saved under `system-test-logs/`:

```bash
python tests/system_test.py
```
