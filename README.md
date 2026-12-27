# openai-responses-client

HTTPS client for creating OpenAI text responses. A community project from Black Belt Badger.

Build and run the offline suite with `stack test` (Stack 3.11.1, GHC 9.10.3).

Related packages: [api](https://github.com/black-belt-badger/openai-responses-api), [demo](https://github.com/black-belt-badger/openai-responses-demo). See [contributor guidance](CONTRIBUTING.md).

The transport suite routes the production request to a temporary loopback HTTP server with a dummy bearer token. It checks the destination, method, path, headers and JSON body, then exercises success, rate-limit and malformed responses. Run it with `stack test`.

## Detailed and streaming responses

Use `createDetailed client payload` for structured status, refusal content, tool calls and errors. The payload can be a TextRequest or another JSON request object. HTTP errors preserve status, request ID and the decoded service error when available. `streamResponse client payload onEvent` requests SSE and delivers text and refusal deltas incrementally. Its final result contains the terminal response, including incomplete and failed outcomes. Treat emitted text as partial until inspecting that result. An EOF before the terminal event is reported as an interrupted stream. Streaming uses a scoped HTTP response and releases the connection when it finishes or the consumer throws.
