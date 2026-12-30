# Client source release checks

Client 0.2.0.0 exposes types from Responses API 0.2 in its public interfaces.
The new Client version identifies the source release using that API series.
Stack pins API commit `4bf5edc870b6cc0fddbc31fb3b03e1b6cd240726`.
Use the [API #116 source distribution](https://github.com/black-belt-badger/openai-responses-api/pull/116),
`openai-responses-api-0.2.0.0.tar.gz`, for the archive check. Its SHA-256 is
`504f287e4489fd6388d0e899a7b739d4b7a7ba16611be72691e82970652a0e52`.

Use GHC 9.10.3, Stack 3.11.1, LTS 24.67 and Cabal 3.16.1.0.
From the Client checkout, set `release` to an empty absolute scratch directory and
`api_archive` to the verified API archive path. Run in Bash.

```sh
set -euo pipefail
unset OPENAI_API_KEY OPENAI_RUN_LIVE
stack --system-ghc --no-install-ghc --lock-file error-on-write test
stack --system-ghc --no-install-ghc --lock-file error-on-write ls dependencies --test \
  > "$release/stack-dependencies.txt"
bash .agents/commands/check-patch.sh
cabal check
cabal sdist --output-directory "$release"
cd "$release"
printf '%s  %s\n' \
  504f287e4489fd6388d0e899a7b739d4b7a7ba16611be72691e82970652a0e52 \
  "$api_archive" | sha256sum --check
sha256sum openai-responses-client-0.2.0.0.tar.gz
tar -xf "$api_archive"
tar -xf openai-responses-client-0.2.0.0.tar.gz
cat > cabal.project <<'EOF'
packages: openai-responses-api-0.2.0.0
          openai-responses-client-0.2.0.0
optimization: False

package openai-responses-client
  tests: True
EOF
{
  printf 'constraints:\n'
  awk '!/^openai-responses-/ {print "  any." $1 " == " $2 ","}' stack-dependencies.txt |
    sed '$s/,$//'
} > cabal.project.freeze
```

If the Cabal cache needs preparation, run
`cabal build --only-download openai-responses-client` to fetch the locked plan
and `cabal build --only-dependencies openai-responses-client` to populate the
store. Then run the archive checks from the same directory with a fresh build
directory.

```sh
cabal build --offline --builddir="$release/dist-qualified" openai-responses-client
cabal test --offline --builddir="$release/dist-qualified" openai-responses-client --test-show-details=direct
cabal haddock --offline --disable-documentation --builddir="$release/dist-qualified" openai-responses-client
mkdir consumer
cp openai-responses-client-0.2.0.0/docs/developer/ClientArchiveProbe.hs consumer/
cd consumer
cabal exec --offline --builddir="$release/dist-qualified" -- ghc -Wall -Werror -hide-all-packages \
  -package base -package http-types \
  -package openai-responses-api-0.2.0.0 -package openai-responses-client-0.2.0.0 \
  ClientArchiveProbe.hs -o client-archive-probe
./client-archive-probe
```

The explicit Haddock target generates the Client HTML. The
`--disable-documentation` option lets Cabal reuse the prepared dependency
libraries for that target.

The probe checks public imports and typed calls from outside the unpacked sources.
The test suite uses synthetic data and loopback HTTP, SSE and WebSocket peers.
It covers successful responses, service and protocol errors, interruption after
partial output, credential redaction and cleanup. Record the archive checksums,
source revisions, dependency versions, command results and any Haddock warnings
for the Demo handoff.
