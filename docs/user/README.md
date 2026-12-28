# Usage

See the [package overview](../../README.md).

## Typed JSON operations

Pass an operation from `OpenAI.Responses.HTTP` to
`OpenAI.Responses.Client.executeResponseRequest`. The operation determines the
success type and supplies the method, request body, parameters and beta options.

```haskell
import qualified OpenAI.Responses as R
import OpenAI.Responses.Client (executeResponseRequest)

-- With OverloadedStrings and an existing client:
-- executeResponseRequest client (R.Retrieve "resp_123" R.retrieveDefaults)
-- executeResponseRequest client (R.BetaRetrieve R.Beta "resp_123" R.retrieveDefaults)
```

`R.Beta` selects the beta query parameter. `R.MultiAgentV1` also sends the
feature opt-in header. List calls fetch one page, so check the returned
`has_more` field before sending the last ID as the next cursor.
The executor handles JSON responses. Use the existing `streamResponse` call
for its incremental SSE interface.

### Streaming tool deltas

The `streamResponse` callback can receive `FunctionCallArgumentsDelta`,
`CustomToolCallInputDelta`, and `MCPCallArgumentsDelta`. Each wraps the
corresponding Responses API event, with its item ID, output index, sequence
number and fragment. Accumulate fragments for the same item if the caller
needs the full payload.

The callback receives frames in wire order, including repeated frames.
Unknown event types arrive as `OtherEvent` with the type name. A delta or
unknown event is provisional until the call returns a terminal response.

### Cancel or resume a stream

Cancelling the thread running an SSE call closes its in-flight HTTP response.
Use the separate Responses cancel operation to request cancellation of a
background response on the server.

For an existing response ID, call `retrieveResponseStream` with
`R.retrieveDefaults { R.startingAfter = R.Present lastSequence }` to request
events strictly after a known checkpoint. The client sets `stream=true` on
the GET. Typed tool deltas carry their sequence number. The caller supplies
the response ID and checkpoint and decides when to resume. EOF before a
terminal event still returns `StreamFailure Interrupted`.

## Responses WebSocket sessions

Use `OpenAI.Responses.WebSocket.withResponsesWebSocket` with an API key to
open a TLS session at `wss://api.openai.com/v1/responses`. Send an
`R.ClientCreate` with `sendResponseEvent` and read typed server events with
`receiveResponseEvent`. Keep one reader per connection and route
`R.ServerStream` events by `R.socketStreamId`. Apply
`R.terminal (R.asStreamEvent (R.socketPayload event))` to distinguish a
terminal result from a provisional event.

When a completed response contains a function call, build the next
`response.create` with `R.socketContinueFunction`, the prior response, the
call, and the function's output. Set the lane and any per-turn options
before sending the command over the same connection. The function result
carries the call ID, and the create carries the previous response ID.

A server rejection arrives as `R.ServerError` on the event stream.
`SocketClosed` carries a peer close code and reason. A connection that ends
without a close frame reports an interruption or a transport error. A
disconnect can leave acceptance of the last command uncertain, so the
client leaves recovery to the caller.

## HTTP timeouts, retries and cleanup

The HTTP manager controls the response timeout. The same setting bounds
individual response-body reads, including SSE waits between chunks. The
default is 30 seconds. Set `managerResponseTimeout` on a manager passed to
`newClientWithManager` to change this or disable it. Time spent in the caller's
SSE callback is outside the read timeout. HTTP timeouts and broken HTTP
connections return `TransportError`, which carries no credentials.

The client disables the HTTP manager's automatic replay for mutations,
including JSON and SSE creates, even when a pooled connection fails.
GET retains the manager's retry policy. Rate-limit responses return to the
caller without an application retry. A failed create can have been accepted
by the server, so reconcile its outcome before sending another create.

Response resources are released on completion, read failure or caller
cancellation. SSE stops after the first terminal event and releases the HTTP
response even if the peer keeps its body open.
