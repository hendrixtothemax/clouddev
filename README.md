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

The `widget-request-api` (an API Gateway REST API) and the `widget-request-handler` Lambda function replace `producer.jar`. A client posts a Widget Request, and the Lambda function validates it and puts it on the `cs5270-requests` queue. The consumer above processes it without any changes.

```
client --POST /widget--> API Gateway (REST, proxy integration) --> widget-request-handler --> SQS request queue --> consumer
```

### Endpoint

There is one endpoint, `POST /widget`. Create, update and delete requests all use it, and the `type` field in the body says which one it is.

The API is a REST API rather than an HTTP API for two reasons: the API Gateway console's **Test** button only works for REST APIs, and the Lambda console's "API Gateway AWS Proxy" test template uses the same event format (v1).

### Request body

The body is a JSON Widget Request with the same fields as the files in `sample-requests/`:

```json
{
  "type": "create",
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
| `type` | yes | `create`, `update` or `delete` |
| `requestId` | yes | non-empty string, set by the client |
| `widgetId` | yes | non-empty string |
| `owner` | yes | letters and spaces only (`[A-Za-z ]+`) |
| `label`, `description` | no | string |
| `otherAttributes` | no | list of `{"name": string, "value": string}` |

`type` uses the short names `create`, `update` and `delete`, not the `WidgetCreateRequest` names in `widgetRequest-schema.json`, because the consumer only accepts the short names (`consumer.py`, `WidgetRequest.from_dict`).

### Responses

Every response body is JSON, with `Content-Type: application/json`.

| Case | Status | Body |
|---|---|---|
| Request queued | `202 Accepted` | `{"requestId": "...", "messageId": "..."}` |
| Body is not valid JSON | `400 Bad Request` | `{"error": "body is not valid JSON"}` |
| Body has no `type` | `400 Bad Request` | `{"error": "missing 'type' attribute"}` |
| `type` is not create, update or delete | `400 Bad Request` | `{"error": "unsupported type '<type>'"}` |
| Another required field is missing or invalid | `400 Bad Request` | `{"error": "<reason>"}` |
| `/widget` with a method other than POST | `405 Method Not Allowed` | `{"error": "..."}` |
| Any other path | `404 Not Found` | `{"error": "..."}` |
| Sending to SQS fails | `500 Internal Server Error` | `{"error": "could not queue request"}` |

A `202` means only that the request is on the queue. The Lambda function doesn't know when, or whether, the consumer processes it.

### Lambda function design

The handler only routes the request and builds the response. The work is done in small helper functions, which can be tested without calling the handler or AWS:

| Function | Job |
|---|---|
| `lambda_handler(event, context)` | Checks for `POST /widget`, calls the helpers, and turns the result or error into an API Gateway response |
| `parse_widget_request(body)` | Decodes the JSON body; raises a validation error for bad JSON or a missing `type` |
| `validate_widget_request(data)` | Checks the rules shared by all types: required fields, the `owner` pattern, the `otherAttributes` shape |
| `handle_create` / `handle_update` / `handle_delete` | Apply any rules for that type, then call `send_to_queue`. The handler picks one from a dict keyed by `type` |
| `send_to_queue(sqs_client, queue_url, data)` | Sends the request to SQS and returns the message ID |

Design choices:

- **The SQS client is passed in.** Unit tests can pass a fake client and run without AWS, in the same way as `SqsRequestReader` in `consumer.py`.
- **Configuration comes from environment variables.** `REQUEST_QUEUE_URL` sets the queue URL and `LOG_LEVEL` sets the log level (default `INFO`). Nothing is hardcoded.
- **Logging.** Each request logs its `requestId`, `type` and outcome to CloudWatch. The log level has to be set in code because the Lambda runtime's default level is `WARNING`.
- **No Powertools at runtime.** The handler reads the raw event dict (`httpMethod`, `path`, `body`), so the deployment zip contains only `widget_request_handler.py`, and boto3 is already in the Lambda runtime. `aws-lambda-powertools` is a development dependency (`requirements-dev.txt`). In the handler, `LambdaContext` is imported only for type checking (`if TYPE_CHECKING:`).
- **Permissions.** The Lambda execution role needs `sqs:SendMessage` on the request queue.

### Test events

The API Gateway test events used in the Lambda console (Step 3) are saved in `lambda/events/`: `create.json`, `update.json`, `delete.json`, `bad-json.json` and `bad-type.json`.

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
