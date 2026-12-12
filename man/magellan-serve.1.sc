magellan-serve(1) "magellan" "OpenCHAMI"

# NAME

magellan serve - Run magellan as a long-lived BMC service (REST API)

# SYNOPSIS

*magellan serve* [OPTIONS]

# DESCRIPTION

The magellan serve command runs magellan as a persistent daemon exposing a REST
API for BMC inventory and power operations. The server runs until it receives
SIGINT or SIGTERM, then drains in-flight requests. The API is backed by the same
shared core as the CLI, so behavior is consistent across front-ends.

# OPTIONS

*--host* _host_
	Host/IP to bind (default: all interfaces)

*--port* _port_
	Port to listen on (default: 8500)

*--tls-cert* _file_
	Path to TLS certificate (enables HTTPS when set with --tls-key)

*--tls-key* _file_
	Path to TLS private key

*--auth-token* _token_
	Require this bearer token on /v1 routes (auth disabled when empty)

*--secrets-file* _file_
	Path to the node secrets file (used to resolve BMC credentials)

*-i, --insecure* _scope_
	Skip TLS certificate verification for the given scope: *none* (verify
	everywhere, the default), *bmc* (BMC connections), *secrets* (the secret
	manager connection), or *both*. The bare form *-i*/*--insecure* (and the
	*true* alias) means *bmc*; *false* means *none*.

*--vendor* _name_
	Force a vendor plugin instead of auto-detecting the BMC vendor for every
	request served by the daemon. Accepted values are *generic*, *hpe*, *dell*,
	*supermicro*, *cray*, and *lenovo* (case-insensitive). Use *generic* to
	bypass vendor plugins entirely. When this flag is not set, the vendor plugin
	is auto-detected per BMC. An unrecognized value is an error and causes the
	daemon to exit at startup.

# ENVIRONMENT VARIABLES

- *SERVER_HOST* / *HOST*: Host/IP to bind
- *SERVER_PORT* / *PORT*: Port to listen on
- *SERVER_TLS_CERT* / *TLS_CERT*: TLS certificate path
- *SERVER_TLS_KEY* / *TLS_KEY*: TLS private key path
- *SERVER_AUTH_TOKEN* / *AUTH_TOKEN*: Bearer token required for /v1 routes
- *SERVER_VENDOR*: Vendor plugin to force for all requests
- *SECRETS_FILE*: Path to node secrets file
- *INSECURE*: TLS verification scope (none, bmc, secrets, both; *true*/*false* accepted)

# AUTHENTICATION

When *--auth-token* is set, all requests to /v1/\* must include an
Authorization: Bearer <token> header. Liveness/readiness endpoints (/healthz,
/readyz) are unauthenticated. For simple testing, generate a token with
tokensmith (https://github.com/OpenCHAMI/tokensmith):

```
token=$(tokensmith --duration 1h)
curl -H "Authorization: Bearer $token" http://localhost:8500/v1/... or https:// if TLS enabled
```

# API ENDPOINTS

## GET /healthz

Liveness probe. Returns 200 OK when the server is running.

Example:

```
curl -s http://localhost:8500/healthz
```

Response:

```
{"status":"ok"}
```

## GET /readyz

Readiness probe. Returns 200 OK when the server is ready.

Example:

```
curl -s http://localhost:8500/readyz
```

Response:

```
{"status":"ready"}
```

## POST /v1/inventory

Crawl one or more BMCs for Redfish inventory. The response is the same
collect-format JSON array emitted by *magellan collect*, so it can be piped
directly into *magellan send*.

Request headers:
- *Content-Type*: application/json
- *Authorization*: Bearer <token> (required if auth enabled)

Body (any of the following):

Single BMC:

```
{
	"bmc": "https://127.0.0.1:5000"
}
```

Multiple BMCs:

```
{
	"bmcs": ["https://172.16.0.10", "https://172.16.0.11"]
}
```

Bare JSON array of BMC URLs:

```
["https://172.16.0.10", "https://172.16.0.11"]
```

Body fields:

- *bmc* (string, optional): a single BMC base URL
- *bmcs* (array of strings, optional): multiple BMC base URLs

At least one BMC is required (via *bmc*, *bmcs*, or a bare array); otherwise a 400 is returned.

Example:

```
curl -s -X POST http://localhost:8500/v1/inventory \\
	-H "Authorization: Bearer $token" \\
	-H "Content-Type: application/json" \\
	-d '{"bmcs":["https://172.16.0.10","https://172.16.0.11"]}'
```

Response headers: *Content-Type*: application/json

Response (200): a JSON array of collect-format objects, ready for *magellan send*:

```
[
	{
		"ID": "x1000c0s0b0",
		"FQDN": "172.16.0.10",
		"User": "admin",
		"Systems": [...],
		"Managers": [...],
		"SchemaVersion": 1
	}
]
```

Pipe straight into *magellan send*:

```
curl -s -X POST http://localhost:8500/v1/inventory \\
	-H "Authorization: Bearer $token" \\
	-H "Content-Type: application/json" \\
	-d '{"bmc":"https://172.16.0.10"}' | magellan send -d @- https://smd.example.com
```

Errors: 400 (missing/invalid body or no BMCs), 401 (bad token), 502 (BMC failure).

## GET /v1/power

Get current power state of a ComputerSystem.

Query parameters:

- *bmc* (required): BMC base URL
- *system* (required): ComputerSystem Redfish ID

Headers:

- *Authorization*: Bearer <token> (required if auth enabled)

Example:

```
curl -s "http://localhost:8500/v1/power?bmc=https://127.0.0.1:5000&system=Node0" \\
	-H "Authorization: Bearer $token"
```

Example with curl flags:

```
curl -s -G http://localhost:8500/v1/power \\
	-H "Authorization: Bearer $token" \\
	--data-urlencode "bmc=https://127.0.0.1:5000" \\
	--data-urlencode "system=Node0"
```

Response (200):

```
{
	"bmc": "https://127.0.0.1:5000",
	"system": "Node0",
	"powerState": "On"
}
```

## GET /v1/power/reset-types

Get supported reset types for a ComputerSystem.

Query parameters:

- *bmc* (required): BMC base URL
- *system* (required): ComputerSystem Redfish ID

Headers:

- *Authorization*: Bearer <token> (required if auth enabled)

Example:

```
curl -s "http://localhost:8500/v1/power/reset-types?bmc=https://127.0.0.1:5000&system=Node0" \\
	-H "Authorization: Bearer $token"
```

Example with curl flags:

```
curl -s -G http://localhost:8500/v1/power/reset-types \\
	-H "Authorization: Bearer $token" \\
	--data-urlencode "bmc=https://127.0.0.1:5000" \\
	--data-urlencode "system=Node0"
```

Response (200):

```
{
	"bmc": "https://127.0.0.1:5000",
	"system": "Node0",
	"resetTypes": ["On", "ForceOff", "GracefulShutdown", "ForceRestart", "Nmi"]
}
```

## POST /v1/power

Submit a power operation or raw reset. Every request is recorded under a stable
action identifier before any BMC I/O, so its final conclusion can be queried
again even if the originating request is cancelled or times out.

Headers:

- *Content-Type*: application/json
- *Authorization*: Bearer <token> (required if auth enabled)

Body (vendor-neutral operation, optional wait):

```
{
	"bmc": "https://127.0.0.1:5000",
	"system": "Node0",
	"operation": "off",
	"wait": true,
	"timeoutSeconds": 120,
	"onConflict": "queue"
}
```

Body (raw reset type):

```
{
	"bmc": "https://127.0.0.1:5000",
	"system": "Node0",
	"resetType": "ForceRestart",
	"onConflict": "reject"
}
```

Fields:

- *bmc* (required): BMC base URL
- *system* (required): ComputerSystem Redfish ID
- *operation* or *resetType* (exactly one required): vendor-neutral operation name or raw Redfish ResetType
- *wait* (optional): if true with operation, confirms transition to expected state
- *timeoutSeconds* (optional): timeout for wait confirmation
- *onConflict* (optional): *queue* (default) waits behind any in-flight action for the same BMC/system; *reject* fails immediately with 409. At most one action per BMC/system executes at a time, so two actions can never interleave on the hardware.

Vendor-neutral operations: on, off, soft-off, force-off, soft-restart, hard-restart, init.

The response always carries the stable *id* and the current *status*. The
*Location* header points at the query endpoint. Status values:

- *confirmed*: the target reached its expected power state (only ever returned when the caller waited long enough to observe it)
- *issued*: the reset was dispatched to the BMC but its effect was not confirmed — including after a client cancel/timeout post-dispatch. An issued action is never reported as confirmed.
- *rejected*: never dispatched (conflict, unsupported operation, or BMC connection failure); the *kind* field explains why
- *cancelled*: the request ended while still queued, so no BMC-side effect is possible
- *not-executed*: still queued when the process shut down
- *queued* / *running*: non-terminal intermediate states

The *kind* field is a stable machine token: *conflict*, *unsupported-operation*,
*dispatch-failed*, *client-cancelled*, *client-timeout*, or *shutdown*.

Responses:

- 200 OK: action reached *confirmed*
- 202 Accepted: action accepted and currently *queued*, *running*, or *issued*
- 400 Bad Request: invalid/missing fields, unknown operation, or *wait* with *resetType*
- 401 Unauthorized: missing/invalid bearer token (if auth enabled)
- 409 Conflict: *onConflict=reject* while the target already has an executing action
- 422 Unprocessable Entity: operation not supported by the target
- 499 Client Closed Request: the caller ended the request before a conclusion (the record remains queryable)
- 502 Bad Gateway: BMC operation failed before dispatch
- 503 Service Unavailable: action not executed because the daemon is shutting down

Response headers: *Content-Type*: application/json, *Location*: /v1/power/actions/<id>

Example response body:

```
{
	"id": "pa_4f8c2a1b9d0e4f3a8c6d2b1e7f0a9c8d",
	"bmc": "https://127.0.0.1:5000",
	"system": "Node0",
	"operation": "off",
	"status": "issued",
	"kind": "client-timeout",
	"terminal": true,
	"dispatchedAt": "2026-12-12T10:00:00.123456789Z",
	"terminalAt": "2026-12-12T10:00:00.321654321Z",
	"createdAt": "2026-12-12T10:00:00.000000000Z",
	"updatedAt": "2026-12-12T10:00:00.321654321Z"
}
```

Client cancellation and request timeouts do not stop a reset that already
reached the BMC; instead the worker stops waiting and records *issued* with the
matching *client-cancelled* or *client-timeout* kind. On SIGINT/SIGTERM the
daemon converges every in-flight action to a terminal record within 15 seconds
and marks queued work *not-executed*.

Example (graceful off with confirmation):

```
curl -s -X POST http://localhost:8500/v1/power \\
	-H "Authorization: Bearer $token" \\
	-H "Content-Type: application/json" \\
	-d '{"bmc":"https://127.0.0.1:5000","system":"Node0","operation":"off","wait":true}'
```

## GET /v1/power/actions/{id}

Look up the current conclusion of one power action by its stable ID. Repeated
queries return an identical result once the action is terminal. Add
*?wait=true* to long-poll until the action terminates.

Example:

```
curl -s http://localhost:8500/v1/power/actions/pa_4f8c2a1b9d0e4f3a8c6d2b1e7f0a9c8d
```

Response (200): the same JSON object returned by POST /v1/power. A 404 is
returned for unknown IDs. When *--power-actions-store* is configured, terminal
records survive a process restart; a restart-interrupted action is reconciled
to *issued* (if it had dispatched) or *not-executed* (if it had not).

## GET /v1/power/actions

List recent action records, newest first. Reads never create records, so the
record count grows only with POST requests.

Query parameters:

- *limit* (optional, default 100): maximum records to return

Response (200):

```
{"actions": [ {"id": "pa_...", "status": "confirmed", "terminal": true, ...} ]}
```

# ERROR RESPONSES

Errors return JSON:

```
{"error": "message"}
```

Common cases: missing query params (400), unknown operation (400), missing/invalid token (401), unsupported operation (422), BMC connectivity/Redfish errors (502).

# TLS VERIFICATION

The daemon connects to BMCs using the URLs provided in requests. By default, TLS
certificate verification is performed. To skip verification (e.g. self-signed
certificates), start the daemon with *--insecure* (global) or pass
*insecure=true* as a query parameter or set the *X-Magellan-Insecure* header to
a truthy value (*true*, *1*, *t*, *yes*, *y*, *on*) on a per-request basis.

```
magellan serve --insecure --port 8500
curl -X POST "http://localhost:8500/v1/inventory?insecure=true" \\
	-H "Content-Type: application/json" \\
	-d '{"bmc":"https://127.0.0.1:5000"}'
```

# VENDOR SELECTION

magellan supports vendor-specific BMC behavior through a plugin system. By
default the daemon auto-detects each BMC's vendor and applies the matching
plugin. Pass *--vendor* (or set *SERVER_VENDOR*) to force a specific plugin for
every request instead:

- *generic*: bypass all vendor plugins and use only the built-in Redfish behavior
- *hpe*, *dell*, *supermicro*, *cray*, *lenovo*: force that vendor's plugin

An unrecognized value is a hard error: the daemon exits at startup rather than
silently falling back to the generic plugin.

```
magellan serve --vendor hpe --port 8500
SERVER_VENDOR=hpe magellan serve
```

# EXAMPLES

Start with HTTPS and token:

```
magellan serve --port 8500 --tls-cert cert.pem --tls-key key.pem --auth-token "$TOKEN"
```

Start on localhost, insecure (dev only):

```
magellan serve --host 127.0.0.1 --port 8080 --insecure
```

Start with the default port (8500) and a secrets file:

```
magellan serve --secrets-file secrets.json
```

Configure with environment variables:

```
SERVER_PORT=9000 SERVER_AUTH_TOKEN="$TOKEN" magellan serve
```

# SEE ALSO

*magellan*(1), *magellan-collect*(1), *magellan-power*(1), *magellan-settings*(1),
*magellan-send*(1)

