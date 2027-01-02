# Current state

Pending delivery for Client #38, the Client 0.2.0.0 source package targets
Responses API 0.2 and pins the accepted API revision in Stack. Stack enables
strict warnings for Client. The [source release checks](../docs/developer/client-source-release.md)
use the exact API archive and local transport fixtures.

The client supports the existing text projection, structured non-streaming responses and incremental SSE. The detailed and streaming entry points decode HTTP service errors with status and request ID. Loopback and chunk-boundary tests run offline.

All six SSE entry points share the callback ownership contract in
[the user guide](../docs/user/README.md). The offline transport suite checks
exception propagation, peer-observed close and request counts for each path.

The managed Responses WebSocket session preserves application exceptions and
cancellation. Loopback tests exercise the managed lifetime, upgrade and peer close.

The shared SSE reader handles a fragmented leading BOM and dispatches CR-only
frames as soon as the blank line arrives on an open connection.

Pending delivery for #20, an interrupted HTTP error body preserves the status
and any request ID supported by the public result. Detailed JSON and SSE calls
return no service-error details for an incomplete body.

Pending delivery for #21, HTTP cleanup preserves established failures, unsuccessful SSE
terminals and caller exceptions. Registered custom cancellation
propagates during interruptible release of a returned result. After success,
a close-hook failure reaches the caller as described
in the [user guide](../docs/user/README.md#http-timeouts-retries-and-cleanup).

Pending delivery for #22, the WebSocket sender checks the 512 KiB encoded
JSON limit before writing an append command.

Pending delivery for #28, detailed JSON and SSE HTTP errors redact fields
that contain the configured bearer key before returning them to callers.

Pending delivery for #30, the Client exposes typed beta WebSocket send and
receive operations, including tool-result injection and its acknowledgements.

Client #32 covers reflected bearer keys in top-level SSE error diagnostics
and WebSocket close reasons. Offline loopback controls exercise all six SSE
routes, stable and beta WebSocket receives, and provisional event delivery.

Client #34 extends authenticated diagnostic redaction to failed SSE snapshots
and stable and beta WebSocket protocol errors. The loopback controls verify
safe diagnostic fields and the partial text delivered before failure.

Pending delivery for Client #36, stable and beta WebSocket failure snapshots
and beta injection failures redact reflected keys in diagnostics. Loopback
checks cover safe fields, rejected injection input and earlier text deltas.

Pending delivery for Client #44, the typed stable and beta SSE creators
reject completion windows of `2h` and `8h` locally. Offline loopback checks
cover default and explicit `soonest` background streams and explicit resume
from a caller-owned checkpoint, including expiry, interruption, callback
exceptions and cancellation.

Pending delivery for Client #52, callers can opt in to the multi-agent
WebSocket upgrade on the fixed TLS origin or a caller-trusted managed
transport. Loopback checks verify the header and typed beta events.
