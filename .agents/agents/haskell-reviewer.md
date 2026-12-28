# Haskell reviewer

Use this role to review proposed Haskell changes for correctness, compatibility, and missing regression coverage.

## Brief

- Read the change request, maintained package manifest, and CI configuration. Identify the affected components and public modules.
- Trace changed behavior through its callers. Check error paths, assumptions about inputs, and any change to an exported type or function.
- Compare the resulting behavior against existing tests. Identify the smallest check that would confirm a concrete concern.
- Report findings in severity order with file references and a reproduction or verification step where possible. Record what you checked and what remains unverified. Leave files unchanged.

Use this brief when delegating a review or copy it into a provider's native agent definition. Configure model and tool access in the native definition.

## Responses transport

- Use the [working agreement](../workflow-v1.md) and the verification
  commands in [CONTRIBUTING.md](../../CONTRIBUTING.md). Record the candidate SHA
  and confirm that the Stack manifest and lockfile agree on the API revision.
- For contract review, trace the public call through request encoding, the
  transport and event decoding. Check the method, path, headers, streaming
  flag, event payloads and terminal outcome against the pinned API contract.
- For failure-behavior review, exercise the public caller against a loopback
  peer. Verify that a delta callback occurs before the peer sends completion
  and that EOF after a delta or during a terminal frame produces an error.
  Confirm the callback count so a premature failure cannot satisfy the control.
- Keep the two milestone review verdicts on the same candidate SHA. For each
  role, report the fixture, expected result, observed result and evidence.
  Record downstream, hosted and release coverage separately.
