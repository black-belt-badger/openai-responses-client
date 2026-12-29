# Current state

The client supports the existing text projection, structured non-streaming responses and incremental SSE. The detailed and streaming entry points decode HTTP service errors with status and request ID. Loopback and chunk-boundary tests run offline.

All six SSE entry points share the callback ownership contract in
[the user guide](../docs/user/README.md). The offline transport suite checks
exception propagation, peer-observed close and request counts for each path.
