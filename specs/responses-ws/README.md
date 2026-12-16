# Runtime Responses WebSocket continuation

`continuation.qnt` models one Sawyer session on one Responses WebSocket
connection.

## Actors and faults

- The client: Sawyer's `Continuation` and the request driver.
- The server: the state of one connection. It holds the context of its
  latest response only, as the public WebSocket mode says.
- The agent layer: it appends items, rewrites the history (compaction, an
  edit, a branch), and changes the settings (model, tools, reasoning,
  instructions). It sends the client no signal.

The spec has these faults:

- The server refuses a `previous_response_id` that it does not hold.
- The server refuses any frame (the connection limit).
- A request ends with no completion after the server answered it
  (a disconnect, a cancel, a timeout).
- The server sends a completion two times.
- The server loses its state while the connection is idle.
- The process restarts and resumes the saved session.

## Invariants for review

- `deltaSound`: the server never builds a context that differs from the full
  input of the client. The baseline plus the new items is the full input.
- `toolsOnce`: the tools of one response run one time at most.
- `usageOnce`: the usage of one response counts one time at most.
- `oneTerminal`: one request accepts one terminal event at most.
- `acceptedIsOwn`: a request accepts only the completion of its own response.
- `sendsBounded`: one request is sent two times at most. The second time is
  the full-context retry after a refusal.
- `noBaselineInFlight`: while a request is in flight, the client holds no
  baseline. A request that does not complete leaves nothing to continue.
- `baselineMatchesServer`: when the baseline names the response that the
  server holds, both have the same context.

`safe` is all of them.

## Old designs

Each old design must keep its counterexample.

- `oldReuse`: the socket of a failed request stays in use, and the client
  accepts any completion. A later request accepts the completion of an
  earlier one (`acceptedIsOwn`), and its tools run two times (`toolsOnce`).
- `oldRetry`: a refused request goes again with no limit (`sendsBounded`).

## Bounds and commands

The history has four items at most. A trace has four requests and four
responses at most. These bounds limit the search. They are not production
values.

```sh
specs/sawyer-responses-ws/check.sh
```

The script simulates 20,000 traces of 30 steps of the fixed design, checks
it with Apalache through 8 steps, and requires the old-design violations. It
also requires three witness violations (`neverContinues`, `neverRecovers`,
`neverReadsTwoResponses`), so the fixed model cannot become vacuous.

## Rust

- `shared/agent-runtime/crates/providers/src/openai_responses/continuation.rs`:
  `Continuation::begin`, `completed`, `refused`, and `reset`.
- `shared/agent-runtime/crates/providers/src/openai_responses/ws.rs`: the driver. A
  connection goes back to the pool only after `response.completed`. A request
  drops every `response.*` frame that arrives before its own
  `response.created`.
- `quint_responses_ws_continuation` replays 300 traces of 30 steps against
  the real type:

  ```sh
  cd shared/agent-runtime && cargo test -p sawyer-runtime-providers --locked quint_ -- --ignored
  ```

- `prop_baseline_plus_delta_equals_the_full_input` checks the rule against an
  oracle server that shares no code with it.

The socket I/O, the timeouts, and the HTTP fallback are not in the spec. The
offline tests in `ws_tests.rs` cover them with a fake server.

## L1b refinement (candidate, Reviews 104–106)

The qnt file is byte-identical to the Sawyer-owned model. Caller-supplied
pre-created error aliases select the existing reconnect or HTTP-fallback
paths; they are classification inputs, not model state or additional retry
authority. The default shared client knows no server-specific aliases.
The driver still calls the real Continuation, with no copied reducer.

No new verification is claimed until the moved driver and full check run.
