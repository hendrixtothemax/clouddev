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

The consumer handles Create, Update and Delete requests. A Delete removes the widget from Bucket 3 (key `widgets/{owner}/{widgetId}`) or from the DynamoDB table (key `id`). An Update or Delete for a widget that doesn't exist is logged as a warning (`Update failed:` / `Delete failed:`) and counted as `update failed` / `delete failed`, because with a standard queue it can arrive before its Create. It deletes each message from the queue after processing it.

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

All three methods send the Widget Request as a JSON body, including `DELETE`. A `POST` creates a widget, so the Lambda function generates its `widgetId` and returns it. A `PUT` or `DELETE` names an existing widget, so its body carries that `widgetId`. The consumer also needs `owner` for every request, so a `DELETE` has to carry it too. API Gateway REST APIs pass a `DELETE` body through to the Lambda function, and Postman and curl can send one.

The API is a REST API rather than an HTTP API for two reasons: the API Gateway console's **Test** button only works for REST APIs, and the Lambda console's "API Gateway AWS Proxy" test template uses the same event format (v1).

### Request body

The body is a JSON Widget Request with the same fields as the files in `sample-requests/`, minus the fields the server sets. For example, the body of a `POST /widget` (no `widgetId`, the server creates it):

```json
{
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
| `widgetId` | `POST`: **not allowed**. `PUT`, `DELETE`: yes | On `POST`, generated by the Lambda function (a new UUID) and returned in the 202. On `PUT` and `DELETE`, a non-empty string naming the widget to change, normally the `widgetId` a `POST` returned. A `POST` body that contains `widgetId` is rejected with a 400 |
| `owner` | yes | non-empty string |
| `type` | **not allowed** | set by the Lambda function from the method. A body that contains `type` is rejected with a 400 |
| `requestId` | **not allowed** | generated by the Lambda function, a new UUID for every request. A body that contains `requestId` is rejected with a 400 |
| `label`, `description`, `otherAttributes` | no | passed to the consumer unchanged, in the same format as the files in `sample-requests/` |

The Lambda function only checks that the required fields are present and are non-empty strings. Optional fields aren't checked; they go on the queue as sent.

The Lambda function adds these fields to the queued message:

- **`type`** (every request), from the HTTP method (`create` for POST, `update` for PUT, `delete` for DELETE). The method is the only way to say what the request does.
- **`requestId`** (every request), a new UUID (`uuid4`), so each request has a unique ID that the client didn't choose. The 202 response returns it, so the client can match the request to the consumer's logs.
- **`widgetId`** (`POST` only), a new UUID (`uuid4`) for the new widget. The 202 response returns it, and the client uses it in later `PUT` and `DELETE` requests.

For example, the `POST` body above is queued as:

```json
{"type": "create", "requestId": "<new uuid>", "widgetId": "<new uuid>", "owner": "Mary Matthews", ...}
```

A typical widget's life:

1. `POST /widget` with `{"owner": "Mary Matthews", "label": "ABC"}` returns `202 {"requestId": "...", "widgetId": "W", "messageId": "..."}`.
2. `PUT /widget` with `{"widgetId": "W", "owner": "Mary Matthews", "label": "XYZ"}` updates it.
3. `DELETE /widget` with `{"widgetId": "W", "owner": "Mary Matthews"}` deletes it.

The queued `type` uses the short names `create`, `update` and `delete`, not the `WidgetCreateRequest` names in `widgetRequest-schema.json`, because the consumer only accepts the short names (`consumer.py`, `WidgetRequest.from_dict`).

### Responses

Every response body from the Lambda function is JSON, with `Content-Type: application/json`.

| Case | Status | Body |
|---|---|---|
| Request queued | `202 Accepted` | `{"requestId": "<generated uuid>", "widgetId": "<generated uuid on POST, from the body on PUT/DELETE>", "messageId": "<SQS message ID>"}` |
| Body is missing or not a JSON object | `400 Bad Request` | `{"error": "request body must be a JSON object"}` |
| Body contains a server-set field (`type` or `requestId`, or `widgetId` on `POST`) | `400 Bad Request` | `{"error": "Do not send 'widgetId' in the body of a POST request. The server sets these fields: type, requestId, widgetId."}` (names the fields that were sent) |
| A required field is missing, empty, or not a string | `400 Bad Request` | `{"error": "Missing or empty required field(s): <fields>"}` |
| `/widget` with another method (GET, PATCH, ...) | `405 Method Not Allowed` | `{"error": "..."}` |
| Any other path | `404 Not Found` | `{"error": "..."}` |
| Sending to SQS fails | `500 Internal Server Error` | `{"error": "could not queue request"}` |

`messageId` is the ID SQS gave the queued message (`MessageId` from `SendMessage`). A `202` means only that the request is on the queue. The Lambda function doesn't know when, or whether, the consumer processes it.

The API only defines `POST`, `PUT` and `DELETE` on `/widget`. API Gateway itself answers any other method or path with `403 {"message": "Missing Authentication Token"}`, so those requests never reach the Lambda function. The Lambda function's 404 and 405 responses are a fallback for events that reach it directly, such as test events in the Lambda console.

### Lambda function design

The handler only routes the request and builds the response. The HTTP method decides the request type. After that, create, update and delete requests are all checked and queued the same way, so one function handles all three. The helper functions can be tested without calling the handler or AWS:

| Function | Job |
|---|---|
| `lambda_handler(event, context)` | Entry point. Passes the event to `widget_request_handler` and turns the result into an API Gateway response |
| `widget_request_handler(event, context)` | Router. Returns 404 for a path other than `/widget`, 405 for a method not in `METHOD_TYPES`, and 400 if the body isn't a JSON object or contains a field in `SERVER_FIELDS`. Otherwise it builds the message with `build_message` and calls `queue_widget_request` |
| `METHOD_TYPES` | Maps each method to its request type: `{"POST": "create", "PUT": "update", "DELETE": "delete"}` |
| `WIDGET_PATH` | The one served path, `/widget` |
| `SERVER_FIELDS` | Fields the handler sets and clients may not send, by request type: `type` and `requestId` for all, plus `widgetId` for `create` |
| `build_message(body, request_type)` | Returns the client's body plus `type` (from the method), a new UUID as `requestId`, and for `create` a new UUID as `widgetId` |
| `parse_body(raw_body)` | Decodes the event body. Returns the body as a dict, or `None` if it is missing, not JSON, or not a JSON object |
| `queue_widget_request(body)` | Checks the required fields, then sends the request to SQS. Returns 400 (missing field), 500 (SQS error) or 202 with the `requestId`, `widgetId` and SQS `messageId` |
| `missing_required_fields(body)` | Returns the names of fields in `REQUIRED_FIELDS` (`requestId`, `widgetId`, `owner`) that are missing, not strings, or blank |
| `send_message_to_sqs(queue_url, message_body)` | Sends the request to SQS as JSON and returns the SQS message ID. Logs and re-raises the error if the send fails |
| `BasicResponse` | Holds a status code and either result data (success) or a reason (error), and builds the response dict with a JSON body and `Content-Type: application/json` |

All three types need the same fields because `consumer.py` (`WidgetRequest.from_dict`) reads `requestId`, `widgetId` and `owner` for every request. A request without them would be thrown away by the consumer. The client sends `owner` (and `widgetId` on `PUT` and `DELETE`), and the handler adds the rest.

Design choices:

- **The method decides the type, not the body.** Clients can't send `type`, so a `POST` can never be queued as a delete, and there is only one place (`METHOD_TYPES`) that maps requests to types.
- **The server makes the IDs.** Every request gets a fresh `uuid4` as `requestId`, and every `POST` gets a fresh `uuid4` as `widgetId`, so IDs are unique and clients can't reuse or collide with one. The 202 returns both, so the client knows which `widgetId` to use for later `PUT` and `DELETE` requests.

  Why the server creates the IDs and returns them: in an application such as a mobile app, neither the user nor the client-side code should decide these values. The client only needs to read them back from the response, using the keys provided for the IDs (`requestId`, `widgetId`). This has two benefits:

  - **The client doesn't have to change.** How IDs are created (the format, the generator, any future rules) lives in the Lambda function, so it can change without updating the app.
  - **IDs are created in a secure environment.** The IDs are made on the server, which the client can't tamper with, rather than on a user's device. A client can't pick, guess or reuse another widget's ID when creating one.
- **The SQS client is a module-level variable (`sqs`).** Unit tests replace it with a fake client, so they run without AWS.
- **The queue URL is hard-coded for now** in `SQS_QUEUE_URL` (the `cs5270-requests` queue). It could later come from an environment variable instead.
- **Logging.** Each request logs its method, `requestId`, `type` and outcome to CloudWatch. The log level has to be set in code because the Lambda runtime's default level is `WARNING`.
- **Permissions.** The Lambda execution role (`LabRole`) needs `sqs:SendMessage` on the request queue. API Gateway needs permission to invoke the Lambda function for each method on `/widget`.

### Deployed resources (us-east-1)

| Resource | Name / ID |
|---|---|
| Lambda function | `widget-request-handler` (Python 3.13, handler `widget_request_handler.lambda_handler`, role `LabRole`) |
| REST API | `widget-request-api` (`5hvnn4rzf8`), resource `/widget` (ID `lvic8z`) |
| Methods | `POST`, `PUT` and `DELETE` on `/widget`, no authorization. Each uses a Lambda proxy integration (`AWS_PROXY`) to `widget-request-handler` |
| Lambda permissions | One invoke permission per method, each limited to that method on `/widget` (`arn:aws:execute-api:us-east-1:264671405801:5hvnn4rzf8/*/<METHOD>/widget`) |
| Stage | `prod`: `https://5hvnn4rzf8.execute-api.us-east-1.amazonaws.com/prod/widget` |

To deploy a code change, zip only the handler and update the function. The API doesn't need redeploying for a code change:

```bash
cd lambda && zip -j /tmp/whr.zip widget_request_handler.py && \
aws lambda update-function-code --function-name widget-request-handler \
  --zip-file fileb:///tmp/whr.zip --profile clouddev
```

After changing the API itself (methods, integrations), redeploy it to `prod`:

```bash
aws apigateway create-deployment --rest-api-id 5hvnn4rzf8 --stage-name prod \
  --description "<what changed>" --profile clouddev
```

A new deployment can take about a minute to reach all of API Gateway's servers. Until then, some requests to a new method get `403 {"message": "Missing Authentication Token"}`.

Example requests. The `POST` returns the new `widgetId`; use it in place of `<widgetId>` for the `PUT` and `DELETE`:

```bash
URL=https://5hvnn4rzf8.execute-api.us-east-1.amazonaws.com/prod/widget
curl -i -X POST   "$URL" -H 'Content-Type: application/json' \
  -d '{"owner":"Mary Matthews","label":"ABC"}'                              # create
curl -i -X PUT    "$URL" -H 'Content-Type: application/json' \
  -d '{"widgetId":"<widgetId>","owner":"Mary Matthews","label":"XYZ"}'      # update
curl -i -X DELETE "$URL" -H 'Content-Type: application/json' \
  -d '{"widgetId":"<widgetId>","owner":"Mary Matthews"}'                    # delete
```

A valid request puts a real message on `cs5270-requests`, and a running consumer will apply it to the widget data.

### Test events

The API Gateway test events used in the Lambda console (Step 3) are saved in `lambda/events/`: `create.json` (POST), `update.json` (PUT), `delete.json` (DELETE), `bad-json.json` and `server-fields-in-body.json`.

## Run tests

Offline tests use the local sample requests and do not call AWS:

```bash
python tests/run_unit_tests.py
```

The offline run includes the Lambda function's tests (`tests/test_widget_request_handler.py`). To run only those:

```bash
python tests/run_unit_tests.py --suite lambda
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
