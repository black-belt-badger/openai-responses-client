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

For a streaming background create, set `background=true` and omit the
completion window or set it to `soonest`. The typed create helpers
`streamTypedResponse` and `streamBetaResponse` return `InvalidResponse`
before sending a request or invoking the callback if the window is `2h`
or `8h`. Use a non-streaming JSON create for those windows.

Use `streamTypedResponse` to receive the pinned stable event types.
A `R.StreamCreated` carries the response ID in
`R.responseId (R.responseCreatedEventResponse event)`.
For each processed event, `R.eventSequence` can supply the next checkpoint,
including for text and refusal deltas. Keep the ID and the last processed
sequence together. Leave the checkpoint alone when an event supplies no
stored-event sequence, including keepalives. Call
`retrieveTypedResponseStream` with that ID and
`R.retrieveDefaults { R.startingAfter = R.Present lastSequence }` to request
events strictly after the checkpoint. The GET sets `stream=true`.

For beta SSE, pass `R.Beta` or `R.MultiAgentV1` to `streamBetaResponse` and
`retrieveBetaResponseStream`. These callbacks receive beta events. Read the
ID from `R.BetaStreamCreated` and the cursor from `R.betaEventSequence`.
Both typed clients return the pinned terminal result, including partial,
unsuccessful and service-error outcomes.

The caller decides when to resume. EOF before a terminal event returns
`StreamFailure Interrupted`. The legacy `streamResponse` and
`retrieveResponseStream` functions keep their projected event and response
types. They validate terminal frames against the pinned wire schema before
projecting the outcome.

The SSE readers accept one leading UTF-8 BOM and LF, CRLF or CR line endings.
A blank line dispatches the event even when the connection stays open.
An unfinished frame at EOF still reports interruption.

## Responses WebSocket sessions

Use `OpenAI.Responses.WebSocket.withResponsesWebSocket` with an API key to
open a TLS session at `wss://api.openai.com/v1/responses`. Send an
`R.ClientCreate` with `sendResponseEvent` and read typed server events with
`receiveResponseEvent`. Keep one reader per connection and route
`R.ServerStream` events by `R.socketStreamId`. Apply
`R.terminal (R.asStreamEvent (R.socketPayload event))` to distinguish a
terminal result from a provisional event.

To opt in to multi-agent mode, use `withMultiAgentResponsesWebSocket`.
It adds `OpenAI-Beta: responses_multi_agent=v1` to the upgrade on the same
TLS origin and path. Use `withMultiAgentResponsesWebSocketUsing` to acquire
a caller-trusted transport for the same managed session. The client sends
the bearer key on that transport and closes it when the session exits.
The beta event operations can also be used on sessions opened with the
existing helpers.
Send `R.BetaClientInject` with `sendBetaResponseEvent`, supplying the response
ID and tool results with their original call IDs. Read each acknowledgement
with `receiveBetaResponseEvent`. Handle `R.BetaServerInjectCreated` and
`R.BetaServerInjectFailed` as protocol events. The failed acknowledgement
carries the rejected input and service error. The beta sender enforces the
same encoded append limit as the stable sender.

When a completed response contains a function call, build the next
`response.create` with `R.socketContinueFunction`, the prior response, the
call, and the function's output. Set the lane and any per-turn options
before sending the command over the same connection. The function result
carries the call ID, and the create carries the previous response ID.

For `content_part_buffer.append`, use `R.bufferAppend` to build a checked
chunk of up to 256 KiB of raw audio. Before sending any append, including a
directly constructed record, `sendResponseEvent` checks the complete encoded
JSON payload. Exactly 524,288 bytes is allowed. A larger append returns
`Left (InvalidSocketMessage "Encoded content_part_buffer.append exceeds 512 KiB")`
locally. No frame is written, and the session can send the next command.

A server rejection arrives as `R.ServerError` on the event stream.
`SocketClosed` carries a peer close code and reason. A connection that ends
without a close frame reports an interruption or a transport error. A
disconnect can leave acceptance of the last command uncertain, so the
client leaves recovery to the caller.

The managed session closes its transport when the action returns, throws, or
is cancelled. Exceptions raised by the action propagate to the caller, including
an output error or a caller-side EOF. A refused connection returns
`SocketTransportFailed`, and a rejected WebSocket upgrade returns
`SocketHandshakeFailed`. To supply a trusted connection and transfer ownership
to the client, use `withResponsesWebSocketUsing`. The bearer key is sent over
the supplied transport. With `withResponsesWebSocketOn`, the caller owns cleanup.

## HTTP timeouts, retries and cleanup

The HTTP manager controls the response timeout. The same setting bounds
individual response-body reads, including SSE waits between chunks. The
default is 30 seconds. Set `managerResponseTimeout` on a manager passed to
`newClientWithManager` to change this or disable it. Time spent in the caller's
SSE callback is outside the read timeout. A transport failure before headers
or while reading a successful response returns `TransportError`. After a non-success status arrives, an
interrupted body read preserves that status. Detailed JSON and SSE calls
return `ApiError status requestId Nothing`, retaining the request ID when
present and safe to display. If a peer reflects the configured bearer key in an
HTTP error, the client omits each affected request ID or service code and
clears an affected service message before returning the error. Other fields
retain their original values. A malformed error body also has no decoded service error. The legacy
`createResponse` call reports only `HttpError status`.

The client disables the HTTP manager's automatic replay for mutations,
including JSON and SSE creates, even when a pooled connection fails.
GET retains the manager's retry policy. Rate-limit responses return to the
caller without an application retry. A failed create can have been accepted
by the server, so reconcile its outcome before sending another create.

Response resources are released on completion, read failure or caller
cancellation. SSE stops after the first terminal event and releases the HTTP
response even if the peer keeps its body open.

The client attempts release once. An established service, decode or stream
failure takes precedence over a secondary close-hook error. For SSE, the same
rule preserves the server's failed or incomplete response and a terminal
service-error event, including stable and beta outcomes carried in `Right`.
The caller receives the original terminal payload. After a successful JSON
call or a completed SSE terminal, an HTTP exception from cleanup produces
`TransportError` and other hook exceptions propagate. A hook can record its
own diagnostic before throwing. Cleanup never replays the request.

If you cancel a worker while it is releasing a returned result, use
`ThreadKilled` or a custom exception registered under `SomeAsyncException`
with `asyncExceptionToException` and `asyncExceptionFromException`. These
exceptions propagate during interruptible cleanup. The exception type
determines precedence. A plain custom exception sent with `throwTo` has the
same behavior as that exception thrown by the hook. It propagates after
success and is discarded after an established failure or unsuccessful SSE
terminal. If a callback already threw or was cancelled, its original exception
remains primary during release.

Across legacy, stable typed and beta SSE create and retrieve calls, an
exception from your event callback propagates to the caller, including an
HTTP exception from another request or asynchronous cancellation. Delivery
stops at that callback, the response closes and the client does not replay
the request. The client's HTTP error handling applies only to its own transport operations.

On a top-level SSE `error` event, the authenticated client clears a message
containing its bearer key and omits affected code and parameter values. Typed
errors retain the sequence number and safe diagnostic fields. A WebSocket
close retains its code and returns an empty reason if the reason contains
the key. Events delivered before either failure remain provisional.

For a failed SSE snapshot, the legacy, stable and beta streaming calls return
the failure and its response ID with reflected credentials cleared from error
diagnostics. A WebSocket protocol error also retains its typed event, status,
lane and safe headers (including the request ID). In both cases an earlier
text delta is still available to the caller as provisional output.

Stable and beta WebSocket `response.failed` events retain the response ID,
sequence number, safe lane and safe error fields. A beta `response.inject.failed`
event also retains the rejected input and error code. Both paths clear reflected
bearer keys from diagnostic messages and preserve previously delivered text.
