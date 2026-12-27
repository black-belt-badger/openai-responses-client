# openai-responses-client

HTTPS client for creating OpenAI text responses. A community project from Black Belt Badger.

Build and run the offline suite with `stack test` (Stack 3.11.1, GHC 9.10.3).

Related packages: [api](https://github.com/black-belt-badger/openai-responses-api), [demo](https://github.com/black-belt-badger/openai-responses-demo). See [contributor guidance](CONTRIBUTING.md).

The transport suite routes the production request to a temporary loopback HTTP server with a dummy bearer token. It checks the destination, method, path, headers and JSON body, then exercises success, rate-limit and malformed responses. Run it with `stack test`.
