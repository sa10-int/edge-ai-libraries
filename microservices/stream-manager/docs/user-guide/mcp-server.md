<!-- SPDX-FileCopyrightText: (C) 2026 Intel Corporation -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# MCP Server

Stream Manager includes a Model Context Protocol (MCP) server. An MCP client, such as an
AI agent, uses it to check the service and to manage streams. The MCP server uses the
same port and the same data as the REST API.

## Endpoint

The MCP server listens at this address:

```text
http://<host>:<port>/mcp
```

The server uses stateless Streamable HTTP. The client sends each request as a `POST`.
The server keeps no session and holds no connection open. A `GET` request to `/mcp`
returns status `405`.

## Settings

| Setting | Environment variable | Default | Purpose |
| --- | --- | --- | --- |
| `MCPEnabled` | `SM_MCP_ENABLED` | `true` | Turns the `/mcp` endpoint on or off. When the value is `false`, `/mcp` returns status `404`. |
| `MCPReadOnly` | `SM_MCP_READ_ONLY` | `false` | When the value is `true`, the server offers only the tools that do not change data. |

An environment variable overrides the value in `config.json`.
Use `true` or `false`. Stream Manager stops at startup if a value is not valid.

To turn off the MCP server in a container:

```bash
docker run -e SM_MCP_ENABLED=false ... intel/stream-manager:latest
```

To allow read access only:

```bash
docker run -e SM_MCP_READ_ONLY=true ... intel/stream-manager:latest
```

See [Configuration](./get-started/configuration.md) for all settings.

> [!WARNING]
> The `/mcp` endpoint has no authentication. The REST API also has no authentication.
> Any client that can reach the port can call the tools.
> Set `MCPReadOnly` to `true` or `MCPEnabled` to `false` for clients that you do not trust.
> Restrict access to the port with a network boundary.

> [!CAUTION]
> The tool `sm_create_stream` makes Stream Manager connect to the address that the
> client gives. A client can use it to reach internal RTSP addresses.
> Set `MCPReadOnly` to `true` if the client must not do this.

## Tools

| Tool | Purpose | Changes data |
| --- | --- | --- |
| `sm_get_status` | Get the version and the current server time. | No |
| `sm_list_streams` | List the attached streams. | No |
| `sm_get_stream` | Get the state of one stream. | No |
| `sm_create_stream` | Attach an RTSP stream. | Yes |
| `sm_update_stream_buffer` | Change the buffer length of a stream. | Yes |
| `sm_delete_stream` | Detach a stream. | Yes |

When `MCPReadOnly` is `true`, the server offers only the tools that have `No` in the last column.

### Tool inputs

| Tool | Input | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `sm_create_stream` | `sensor_id` | string | Yes | Name of the camera or sensor. |
| `sm_create_stream` | `source_uri` | string | Yes | RTSP or RTSPS address of the video. Do not put a user name or password in the address. |
| `sm_create_stream` | `buffer_length` | integer | No | Buffer length in seconds. The value must be from 5 to 300. If you omit it, the server uses its default. |
| `sm_get_stream` | `stream_id` | string | Yes | Identifier from `sm_list_streams` or `sm_create_stream`. |
| `sm_update_stream_buffer` | `stream_id` | string | Yes | Identifier of the stream. |
| `sm_update_stream_buffer` | `buffer_length` | integer | Yes | New buffer length in seconds. The value must be from 5 to 300. |
| `sm_delete_stream` | `stream_id` | string | Yes | Identifier of the stream. |

The tools `sm_get_status` and `sm_list_streams` have no input.

All times are in RFC 3339 format, in UTC. An example is `2026-06-15T14:12:01Z`.

> [!NOTE]
> A new stream starts in the state `connecting`. When the camera is reachable, the state
> changes to `buffering`. This can take about 15 seconds, because Stream Manager waits for the
> first time reference from the camera. When the camera is not reachable, the state changes
> to `failed`. Call `sm_get_stream` to read the state.

> [!NOTE]
> `sm_delete_stream` fails with the error `active_dependency` while a recording uses the
> stream. Stop the recording first.

## Results

A tool that succeeds returns the same JSON as the matching REST endpoint.
The result contains the data in `structuredContent`. `sm_get_status` also returns
`server_time`.

A tool that fails returns a result with `isError` set to `true`. The text of the result is
a JSON object with these fields:

| Field | Description |
| --- | --- |
| `error_code` | The error code. The codes are the same as the REST error codes. |
| `error_detail` | A description of the error. |
| `hint` | The next step to try. The hint names only the tools that the server offers. |

An example:

```json
{"error_code":"stream_not_found","error_detail":"stream not found","hint":"Call sm_list_streams to get a valid stream_id."}
```

See the [API Reference](./api-reference.md) for the list of error codes.

## Connect a Client

Use any MCP client that supports Streamable HTTP. Give the client the endpoint address.

You can also send the requests yourself. The `Accept` header must list both
`application/json` and `text/event-stream`.

```bash
curl -s -X POST http://localhost:<port>/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

To call a tool, use the method `tools/call`:

```bash
curl -s -X POST http://localhost:<port>/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sm_get_status","arguments":{}}}'
```

## Host Header and Reverse Proxy

The server protects against DNS rebinding. It returns status `403` to a request that arrives
on a loopback address (`127.0.0.1` or `::1`) and has a `Host` header that is not `localhost`
or a loopback address. Requests that arrive on other addresses are not affected.
This includes requests from other hosts and from other containers.

If a reverse proxy on the same host sends requests to `127.0.0.1`, set the `Host` header
to `localhost`. For nginx, use this line:

```text
proxy_set_header Host localhost;
```

Configure the proxy not to buffer responses.

## Logs

The server writes one log line for each tool call. The line contains the tool name, the
result, the error code, and the duration. The line does not contain the tool inputs.
