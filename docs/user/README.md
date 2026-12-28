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
