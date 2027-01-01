# Contributing

Before editing for a GitHub issue, use its Development section or `gh issue develop` to create or reuse a linked branch containing the issue number. Open a pull request against main.

## Local verification

Edit package.yaml and regenerate the Cabal file with Stack. Run `stack test` and `bash .agents/commands/check-patch.sh`. Name Hspec modules *Spec.hs and export spec. Tests run offline after dependencies have been installed. Stack and CI enable the manual `strict` flag. Cabal builds use `-Wall` by default. See the [source release checks](docs/developer/client-source-release.md) for archive qualification.

## Verify streaming over a local connection

Run the public streaming caller and its interruption controls with:

```sh
stack test --test-arguments='--match streamResponse'
```

[TransportSpec](test/TransportSpec.hs) calls `streamResponse` with
`TextRequest "fixture-model" "hello"` and a synthetic bearer token. A Warp
loopback peer checks the POST path, headers and JSON body, including
`"stream": true`. It flushes `TextDelta "part"` and waits for acknowledgement
from the caller's callback before sending a completion event for
`resp_local`. The caller must receive the delta exactly once before the
peer can send that event.

The same fixture ends the HTTP body immediately after the delta or partway
through the completion frame. Both cases must deliver exactly one
provisional delta and return `Left (StreamFailure Interrupted)`. A missing
callback acknowledgement makes the peer send an invalid event, so a client
that buffers callbacks until EOF fails the test.

## Record review and integration evidence

Follow the [working agreement](.agents/workflow-v1.md) and
[reviewer brief](.agents/agents/haskell-reviewer.md). Record the base and head,
the API revision from both `stack.yaml` and `stack.yaml.lock`, and the commands,
results and coverage limits. For the client milestone, preserve separate
contract and failure-behavior verdicts for the same pinned client revision.

Use one ordinary client change for independent reconstruction from its
GitHub issue, PR diff and CI logs. Link the evidence and summarize any
private reports. Before an authorized merge, record the combined tree and
recheck the base and head. After integration, verify the landed revision
and push CI, then update the dated handoff with the remaining evidence and
its owner. Track downstream acceptance, publication and hosted service
verification separately.

## Interpreting resumed stream sequences

The stable and beta loopback tests save sequence 7, ignore the keepalive
for checkpointing and request `starting_after=7` once. The normal first
delta is 8. When the fixture instead sends 9, 7 or 6, the callback receives
that number and the text as sent. A terminal event completes the request.
EOF leaves the delivered text available and reports `Interrupted`.

These cases exercise the client against synthetic replies. They establish
no guarantee about provider ordering. The client delivers the events as
received, without reordering or deduplicating them. The caller decides
whether to resume again. GET requests retain the HTTP manager’s retry policy.
