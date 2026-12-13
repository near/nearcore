# Code Style

This document specifies the code style to use in the nearcore repository. The
primary goal here is to achieve consistency, maintain it over time, and cut down
on the mental overhead related to style choices.

Right now, `nearcore` codebase is not perfectly consistent, and the style
acknowledges this. It guides newly written code and serves as a tie breaker for
decisions. Rewriting existing code to conform 100% to the style is not a goal.
Local consistency is more important: if new code is added to a specific file,
it's more important to be consistent with the file rather than with this style
guide.

This is a live document, which intentionally starts in a minimal case. When
doing code-reviews, consider if some recurring advice you give could be moved
into this document.

## Formatting

Use `rustfmt` for minor code formatting decisions. This rule is enforced by CI

**Rationale:** `rustfmt` style is almost always good enough, even if not always
perfect. The amount of bike shedding saved by `rustfmt` far outweighs any
imperfections.

## Idiomatic Rust

While the most important thing is to solve the problem at hand, we strive to
implement the solution in idiomatic Rust, if possible. To learn what is
considered idiomatic Rust, a good start are the
[Rust API guidelines](https://rust-lang.github.io/api-guidelines/about.html)
(but keep in mind that `nearcore` is not a library with public API, not all
advice applies literally).

When in doubt, ask question in the [Rust
🦀](https://near.zulipchat.com/#narrow/stream/300659-Rust-.F0.9F.A6.80) Zulip
stream or during code review.

**Rationale:**

- *Consistency*: there's usually only one idiomatic solution amidst many
  non-idiomatic ones.
- *Predictability*: you can use the APIs without consulting documentation.
- *Performance, ergonomics and correctness*: language idioms usually reflect
  learned truths, which might not be immediately obvious.

## Style

This section documents all micro-rules which are not otherwise enforced by
`rustfmt`.

### Avoid fully qualified paths

Don't use fully qualified paths like `std::collections::HashMap::new()`. Add a
`use` declaration and reference the type directly. This applies to all Rust
code — production, tests, and examples.

```rust
// GOOD
use std::collections::HashMap;

let map = HashMap::new();

// BAD
let map = std::collections::HashMap::new();
```

An exception are macro invocations that are conventionally called with a short
crate prefix to make their origin obvious and avoid name collisions — most
notably `tracing::` (see [Tracing](#tracing)) and `anyhow::anyhow!`. Keep the
prefix on these.

**Rationale:** Readability and consistency. Imports aggregate dependencies at
the top of the file, making it easy to see what the module uses at a glance.

### Borrow `Arc` with `as_ref`

To borrow from an `Arc<T>` or `Arc<dyn Trait>`, use `arc.as_ref()` rather than
`&*arc`.

```rust
// GOOD
fn use_account(account: &AccountId) { ... }
use_account(arc_account.as_ref());

// BAD
fn use_account(account: &AccountId) { ... }
use_account(&*arc_account);
```

**Rationale:** Both compile to the same thing, but `as_ref()` makes the intent
explicit and reads more cleanly. This is a deliberate exception to
[Avoid `AsRef::as_ref`](#avoid-asrefas_ref) — `Arc` (and `Rc`/`Box`) implement
`AsRef<T>` only for their inner value `T`, so the ambiguity that motivates
that rule does not arise here.

### Avoid `AsRef::as_ref`

When you have some concrete type, prefer `.as_str`, `.as_bytes`, `.as_path` over
generic `.as_ref`. Only use `.as_ref` when the type in question is a generic
`T: AsRef<U>`.

```rust
// GOOD
fn log_validator(account_id: AccountId) {
    metric_for(account_id.as_str())
       .increment()
}

// BAD
fn log_validator(account_id: AccountId) {
    metric_for(account_id.as_ref())
       .increment()
}
```

Note that `Option::as_ref`, `Result::as_ref` are great, do use them! The same
applies to `Arc::as_ref` (and `Rc`/`Box`) when borrowing the inner value — see
[Borrow `Arc` with `as_ref`](#borrow-arc-with-as_ref).

**Rationale:** Readability and churn-resistance. There might be more than one
`AsRef<U>` implementation for a given type (with different `U`s). If a new
implementation is added, some of the `.as_ref()` calls might break. See also
this [issue](https://github.com/rust-lang/rust/issues/62586).

### Avoid references to `Copy`-types

Various generic APIs in Rust often return references to data (`&T`). When `T` is
a small `Copy` type like `i32`, you end up with `&i32` while many API expect
`i32`, so dereference has to happen *somewhere*. Prefer dereferencing as early
as possible, typically in a pattern:

```rust
// GOOD
fn compute(map: HashMap<&'str, i32>) {
    if let Some(&value) = map.get("key") {
        process(value)
    }
}
fn process(value: i32) { ... }

// BAD
fn compute(map: HashMap<&'str, i32>) {
    if let Some(value) = map.get("key") {
        process(*value)
    }
}
fn process(value: i32) { ... }
```

**Rationale:** If the value is used multiple times, dereferencing in the pattern
saves keystrokes. If the value is used exactly once, we just want to be
consistent. Additional benefit of early deref is reduced scope of borrow.

Note that for some *big* `Copy` types, notably `CryptoHash`, we sometimes use
references for performance reasons. As a rule of thumb, `T` is considered *big* if
`size_of::<T>() > 2 * size_of::<usize>()`.

### Prefer for loops over `for_each` and `try_for_each` methods

Iterators offer `for_each` and `try_for_each` methods which allow executing
a closure over all items of the iterator. This is similar to using a for loop
but comes with various complications and may lead to less readable code.  Prefer
using a loop rather than those methods, for example:

```rust
// GOOD
for outcome_with_id in result? {
    *total_gas_burnt = total_gas_burnt
        .checked_add_result(outcome_with_id.outcome.gas_burnt)?;
    outcomes.push(outcome_with_id);
}

// BAD
result?.into_iter().try_for_each(
    |outcome_with_id: ExecutionOutcomeWithId| -> Result<(), RuntimeError> {
        *total_gas_burnt = total_gas_burnt
            .checked_add_result(outcome_with_id.outcome.gas_burnt)?;
        outcomes.push(outcome_with_id);
        Ok(())
    },
)?;
```

**Rationale:** The `for_each` and `try_for_each` method don’t play nice with
`break` and `continue` statements nor do they mesh well with async IO (since
`.await` inside of the closure isn’t possible). And while `try_for_each` allows
for the use of question mark operator, one may end up having to uses it twice:
once inside the closure and second time outside the call to `try_for_each`.
Furthermore, usage of the functions often introduce some minor syntax noise.

There are situations when those methods may lead to more readable code. Common
example are long call chains. Even then such code may evolve with the closure
growing and leading to less readable code. If advantages of using the methods
aren’t clear cut, it’s usually better to err on side of more imperative style.

Lastly, anecdotally the methods (e.g. when used with `chain` or `flat_map`) may
lead to faster code. This intuitively makes sense but it’s worth to keep in
mind that compilers are pretty good at optimizing and in practice may generate
optimal code anyway. Furthermore, optimizing code for readability may be more
important (especially outside of hot path) than small performance gains.

### Prefer `to_string` to `format!("{}")`

Prefer calling `to_string` method on an object rather than passing it through
`format!("{}")` if all you’re doing is converting it to a `String`.

```rust
// GOOD
let hash = block_hash.to_string();
let msg = format!("{}: failed to open", path.display());

// BAD
let hash = format!("{block_hash}");
let msg = path.display() + ": failed to open";
```

**Rationale:** `to_string` is shorter to type and also faster.

### Import Granularity

Group imports by module, but not deeper:

```rust
// GOOD
use std::collections::{hash_map, BTreeSet};
use std::sync::Arc;

// BAD - nested groups.
use std::{
    collections::{hash_map, BTreeSet},
    sync::Arc,
};

// BAD - not grouped together.
use std::collections::BTreeSet;
use std::collections::hash_map;
use std::sync::Arc;
```

This corresponds to `"rust-analyzer.imports.granularity.group": "module"` setting
in rust-analyzer
([docs](https://rust-analyzer.github.io/manual.html#rust-analyzer.imports.granularity.group)).

**Rationale:** Consistency, matches existing practice.

### Import Blocks

Do not separate imports into groups with blank lines. Write a single block of
imports and rely on `rustfmt` to sort them.

```rust
// GOOD
use crate::types::KnownPeerState;
use borsh::BorshSerialize;
use near_primitives::utils::to_timestamp;
use near_store::{DBCol::Peers, Store};
use rand::seq::SliceRandom;
use std::collections::HashMap;
use std::net::SocketAddr;

// BAD -- several groups of imports
use std::collections::HashMap;
use std::net::SocketAddr;

use borsh::BorshSerialize;
use rand::seq::SliceRandom;

use near_primitives::utils::to_timestamp;
use near_store::{DBCol::Peers, Store};

use crate::types::KnownPeerState;
```

**Rationale:** Consistency, ease of automatic enforcement. Today, stable rustfmt
can't split imports into groups automatically, and doing that manually
consistently is a chore.

### Derives

When deriving an implementation of a trait, specify a full path to the traits provided by the
external libraries:

```rust
// GOOD
#[derive(Copy, Clone, serde::Serialize, thiserror::Error, strum::Display)]
struct Grapefruit;

// BAD
use serde::Serialize;
use thiserror::Error;
use strum::Display;

#[derive(Copy, Clone, Serialize, Error, Display)]
struct Banana;
```

As an exception to this rule, it is okay to use either style when the derived trait already
includes the name of the library (as would be the case for `borsh::BorshSerialize`.)

**Rationale:** Specifying a full path to the externally provided derivations here makes it
straightforward to differentiate between the built-in derivations and those provided by the
external crates. The surprise factor for derivations sharing a name with the standard
library traits (`Display`) is reduced and it also acts as natural mechanism to tell apart names
prone to collision (`Serialize`), all without needing to look up the list of imports.

### Arithmetic integer operations

Use methods with an appropriate overflow handling over plain arithmetic operators (`+-*/%`) when
dealing with integers.

```
// GOOD
a.wrapping_add(b);
c.saturating_sub(2);
d.widening_mul(3);   // NB: unstable at the time of writing
e.overflowing_div(5);
f.checked_rem(7);

// BAD
a + b
c - 2
d * 3
e / 5
f % 7
```

If you’re confident the arithmetic operation cannot fail,
`x.checked_[add|sub|mul|div](y).expect("explanation why the operation is safe")` is a great
alternative, as it neatly documents not just the infallibility, but also *why* that is the case.

This convention may be enforced by the `clippy::arithmetic_side_effects` and
`clippy::integer_arithmetic` lints.

**Rationale:** By default the outcome of an overflowing computation in Rust depends on a few
factors, most notably the compilation flags used. The quick explanation is that in debug mode the
computations may panic (cause side effects) if the result has overflowed, and when built with
optimizations enabled, these computations will wrap-around instead.

For nearcore and neard we have opted to enable the panicking behavior regardless of the
optimization level. By doing it this we hope to prevent accidental stabilization of protocol
mis-features that depend on incorrect handling of these overflows or similarly scary silent bugs.
The downside to this approach is that any such arithmetic operation now may cause a node to crash,
much like indexing a vector with `a[idx]` may cause a crash when `idx` is out-of-bounds. Unlike
indexing, however, developers and reviewers are not used to treating integer arithmetic operations
with the due suspicion. Having to make a choice, and explicitly spell out, how an overflow case
ought to be handled will result in an easier to review and understand code and a more resilient
project overall.

### Message capitalization

Don't capitalize string literal messages in `tracing` events, error messages,
`Option::expect`, `panic!`, and similar. Omit trailing punctuation as well.

```rust
// GOOD
tracing::info!("received block");
return Err(anyhow::anyhow!("failed to open file"));
let value = opt.expect("value must be set");
panic!("unreachable branch");

// BAD
tracing::info!("Received block.");
return Err(anyhow::anyhow!("Failed to open file"));
let value = opt.expect("Value must be set!");
panic!("Unreachable branch!");
```

**Rationale:** Consistency. Messages are often chained into larger contexts
(log lines, error chains), where surrounding text already supplies a capital
letter and punctuation.

## Standard Naming

- Use `-` rather than `_` in crate names and in corresponding folder names.
- Avoid single-letter variable names especially in long functions.  Common `i`,
  `j` etc. loop variables are somewhat of an exception but since Rust encourages
  use of iterators those cases aren’t that common anyway.
- Follow standard [Rust naming patterns](https://rust-lang.github.io/api-guidelines/naming.html) such as:
  - Don’t use `get_` prefix for getter methods.  A getter method is one which
    returns (a reference to) a field of an object.
  - Use `set_` prefix for setter methods.  An exception are builder objects
    which may use different a naming style.
  - Use `into_` prefix for methods which consume `self` and `to_` prefix for
    methods which don’t.
- Use `get_block_header` rather than `get_header` for methods which return
  a block header.
- Don’t use `_by_hash` suffix for methods which lookup chain objects (blocks,
  chunks, block headers etc.) by their hash (i.e. their primary identifier).
- Use `_by_height` and similar suffixes for methods which lookup chain objects
  (blocks, chunks, block headers etc.) by their height or other property which
  is not their hash.

**Rationale:** Consistency.

## Documentation

<!-- cspell:ignore stkb -->
When writing documentation in `.md` files, wrap lines at approximately 80
columns.

```markdown
<!-- GOOD -->
Manually reflowing paragraphs is tedious. Luckily, most editors have this
functionality built in or available via extensions. For example, in Emacs you
can use `fill-paragraph` (<kbd>M-q</kbd>), (neo)vim allows rewrapping with `gq`,
and VS Code has `stkb.rewrap` extension.

<!-- BAD -->
One sentence per-line is also occasionally used for technical writing.
We avoid that format though.
While convenient for editing, it may be poorly legible in unrendered form

<!-- BAD -->
Definitely don't use soft-wrapping. While markdown mostly ignores source level line breaks, relying on soft wrap makes the source completely unreadable, especially on modern wide displays.
```

## [Tracing](https://tracing.rs)

When emitting events and spans with `tracing`, use structured fields rather than
string formatting to include variable data. Always specify the `target`
explicitly, using the crate name or module path (e.g. `chain::client`) to group
related events.

```rust
// GOOD - structured fields with lowercase message
debug!(
    target: "client",
    validator_id = self.client.validator_signer.get().map(|vs| {
        tracing::field::display(vs.validator_id())
    }),
    %hash,
    "block.previous_hash" = %block.header().prev_hash(),
    "block.height" = block.header().height(),
    %peer_id,
    was_requested,
    "received block"
);

// BAD - inline string formatting with capitalization
debug!(
    target: "client",
    "{:?} Received block {} <- {} at {} from {}, requested: {}",
    self.client.validator_signer.get().map(|vs| vs.validator_id()),
    hash,
    block.header().prev_hash(),
    block.header().height(),
    peer_id,
    was_requested
);
```

**Rationale:** Structured events are the core value proposition of the tracing
ecosystem. They allow for immediately actionable data without post-processing,
especially with advanced subscribers that output JSON or publish to distributed
systems like OpenTelemetry. Structured logging also generally executes faster
when logs are enabled.

**Always use the `tracing::` qualifier** - Never use unqualified logging macros:

```rust
// GOOD - explicit qualifier
tracing::error!(target: "client", ?err, "failed to process");
tracing::info!(target: "sync", height, "state sync started");

// BAD - unqualified macros
error!(target: "client", ?err, "failed to process");
info!(target: "sync", height, "state sync started");
```

**Rationale:** Explicit qualification improves code clarity by making it immediately obvious that tracing infrastructure is being used. It also prevents naming conflicts with other logging libraries or macros, and makes the code easier to search and refactor.

### Message Format Conventions

Follow these conventions for consistent, machine-friendly log messages:

1. **Use lowercase** - Start messages with a lowercase letter
2. **No ending punctuation** - Omit periods, ellipsis, or other punctuation
3. **Use commas for continuation** - When a message contains multiple clauses, use commas instead of periods to connect them

```rust
// GOOD - comma for continuation
tracing::warn!(target: "sync", "failed to connect, retrying in 200ms");
tracing::error!(target: "store", "database locked, waiting for release");

// BAD - period creates sentence fragment
tracing::warn!(target: "sync", "failed to connect. retrying in 200ms");
tracing::error!(target: "store", "database locked. waiting for release");
```

**Rationale:** Using commas instead of periods maintains message flow and avoids creating sentence fragments. This keeps messages concise and parsable while still conveying multiple pieces of information.

4. **Fields before message** - Place all structured fields before the message string
5. **Remove redundant prefixes** - Don't repeat context from `target` or log level

```rust
// GOOD
debug!(target: "sync", height, "transition to state sync");
error!(target: "client", ?err, "failed to process block");

// BAD
debug!(target: "sync", "Sync: Transition to State Sync...");
error!(target: "client", "Error: failed to process block: {:?}", err);
```

### Field Formatting

Use the appropriate prefix for each field type:

- `field` - Include field by name (Debug by default)
- `field = expr` - Explicitly compute and assign a value
- `?field` - Force Debug formatting (`{:?}`)
- `%field` - Force Display formatting (`{}`)

**Recommended field ordering:**

```rust
log_macro!(
    target: "target_name",     // 1. Target (always required)
    field1,                     // 2. Simple field references
    field2 = expr,              // 3. Computed fields
    ?debug_field,               // 4. Debug-formatted fields
    %display_field,             // 5. Display-formatted fields
    "message string"            // 6. Message always last
);
```

### Additional Examples

**Complex fields with context:**

```rust
// GOOD
warn!(
    target: "sync",
    %peer = peer.peer_info,
    peer_height = peer.highest_block_height,
    "banning peer for insufficient headers"
);

// BAD
warn!(
    target: "sync",
    "ban a peer: {}, for not providing enough headers. Peer's height: {}",
    peer.peer_info,
    peer.highest_block_height
);
```

**Error logging with context:**

```rust
// GOOD
error!(
    target: "runtime",
    thread_name = "worker",
    task_id = task.id,
    ?err,
    "failed to spawn thread"
);

// BAD - missing context
error!(target: "runtime", "failed to spawn the thread: {}", err);
```

**Rationale for these conventions:**

- **Searchability:** Structured fields enable precise querying and filtering
- **Automation:** Log aggregation tools (Loki, Elasticsearch, OpenTelemetry) can
  automatically parse and index structured data
- **Consistency:** Predictable format improves readability and reduces cognitive load
- **Machine-friendly:** Lowercase, un-punctuated messages are easier for automated
  systems to parse and analyze

### Spans

Use the [spans](https://docs.rs/tracing/latest/tracing/#spans) to introduce
context and grouping to and between events instead of manually adding such
information as part of the events themselves. Most of the subscribers ingesting
spans also provide a built-in timing facility, so prefer using spans for measuring
the amount of time a section of code needs to execute.

Give spans simple names that make them both easy to trace back to code, and to
find a particular span in logs or other tools ingesting the span data. If a
span begins at the top of a function, prefer giving it a name of that function,
otherwise prefer a `snake_case` name.

When instrumenting asynchronous functions the [`#[tracing::instrument]`][instrument] macro or the
`Future::instrument` is **required**. Using `Span::entered` or a similar method that is not aware
of yield points will result in incorrect span data and could lead to difficult to troubleshoot
issues such as stack overflows.

Always explicitly specify the `level`, `target`, and `skip_all` options and do not rely on the
default values. `skip_all` avoids adding all function arguments as span fields which can lead
recording potentially unnecessary and expensive information. Carefully consider which information
needs recording and the cost of recording the information when using the `fields` option.

[instrument]: https://docs.rs/tracing-attributes/latest/tracing_attributes/attr.instrument.html

```rust
#[tracing::instrument(
    level = "trace",
    target = "network",
    "handle_sync_routing_table",
    skip_all
)]
async fn handle_sync_routing_table(
    clock: &time::Clock,
    network_state: &Arc<NetworkState>,
    conn: Arc<connection::Connection>,
    rtu: RoutingTableUpdate,
) {
    ...
}
```

In regular synchronous code it is fine to use the regular span API if you need to instrument
portions of a function without affecting the code structure:

```rust
fn compile_and_serialize_wasmer(code: &[u8]) -> Result<wasmer::Module> {
    // Some code...
    {
        let _span = tracing::debug_span!(target: "vm", "compile_wasmer").entered();
        // ...
        // _span will be dropped when this scope ends, terminating the span created above.
        // You can also `drop` it manually, to end the span early with `drop(_span)`.
    }
    // Some more code...
}
```

**Rationale:** Much as with events, this makes the information provided by spans
structured and contextual. This information can then be output to tooling in an
industry standard format, and can be interpreted by an extensive ecosystem of
`tracing` subscribers.

### Event and span levels

`INFO` is the default level for validator nodes. `DEBUG` is appropriate for
development and test nodes.

For unusual events, pick the level by how the event affects the node, not by
how "interesting" it feels. The key distinction between `DEBUG`, `WARN`, and
`ERROR` for unusual events is severity and recoverability:

- **`DEBUG`**: something unusual happened, but the node handled it gracefully
  and continues operating with no degradation.
- **`WARN`**: something unexpected happened and the node is now in a degraded
  state (slow, partially functional, etc.), but can plausibly recover on its
  own or with operator action.
- **`ERROR`**: something unexpected happened that the node is unlikely to
  recover from without intervention.

The full level breakdown (also covering routine events at `TRACE`, `DEBUG`, and
`INFO`):

- `TRACE` — tracing method execution and arbitrary fine-grained debug output.
  Not expected to be enabled globally; typically turned on for a specific target
  when debugging a particular issue or collecting performance traces. Anything
  related to the node's routine participation in the network (steady-state
  operation, keeping up with chain head, housekeeping, etc.) belongs here.
- `DEBUG` — information useful to protocol developers but not to validators.
  Covers two kinds of events:
  1. Significant actions the node takes at the network level — for example,
     producing a block or a chunk, or validating a state witness.
  2. Unusual conditions that the node handled gracefully and continues
     operating normally after — for example, receiving an invalid or
     irrelevant state witness, or rejecting a block as invalid.
- `INFO` — significant state changes that indicate the node is operating
  normally and are useful to validators. This is the default level for
  validator nodes. Examples: node started state sync, node fell out of sync.
- `WARN` — the node is, or is about to be, in a degraded state (slow,
  partially functional, suboptimal) with a realistic path to self-recovery or
  operator-driven recovery. These should be actionable by the validator where
  possible. Examples:
  - use of deprecated config keys;
  - OS network configuration (e.g. buffer sizes) is suboptimal and may cause
    slow communication with other nodes;
  - GC is not keeping up with block production (the distance between the header
    head and the GC head grows over time) — the message should suggest how to
    address it (which config values to adjust).
- `ERROR` — something unexpected happened that the node is unlikely to recover
  from on its own, but which is not severe enough to crash the node with a
  panic. Errors are expected to be reported upstream so the root cause can be
  investigated.

## Metrics

Consider adding metrics to new functionality. For example, how often each type
of error was triggered, how often each message type was processed.

**Rationale:** Metrics are cheap to increment, and they often provide a significant
insight into operation of the code, almost as much as logging. But unlike logging
metrics don't incur a significant runtime cost.

### Naming

Prefix all `nearcore` metrics with `near_`. Follow the
[Prometheus naming convention](https://prometheus.io/docs/practices/naming/)
for new metrics.

**Rationale:** The `near_` prefix makes it trivial to separate metrics exported
by `nearcore` from other metrics, such as metrics about the state of the machine
that runs `neard`.

### Performance

In most cases incrementing a metric is cheap enough never to give it a second
thought. However accessing a metric with labels on a hot path needs to be done
carefully.

If a label is based on an integer, use a faster way of converting an integer
to the label, such as the `itoa` crate.

For hot code paths, re-use results of `with_label_values()` as much as possible.

**Rationale:** We've encountered issues caused by the runtime costs of
incrementing metrics before. Avoid runtime costs of incrementing metrics too
often.

## Testing

### Do not read metrics in tests

Do not read metric values in tests. The need to assert on a metric often shows
a design that is hard to test. Consider returning a more expressive value, such
as an enum that says what the function did, or assert on stored data. If nothing
else shows the event, add a per-instance counter gated by
`#[cfg(feature = "test_features")]` and update it next to the metric.

**Rationale:** Metrics are process-global. A test that reads one also sees
increments from other tests in the same process, so its result depends on which
tests ran before and alongside it. CI runs each test in its own process with
nextest, but `cargo test` runs tests as threads of one process.

### Do not change production defaults globally for tests

Do not give a constant, default or setting a different value in test builds
with `#[cfg(test)]`, `#[cfg(feature = "test_features")]` or `cfg!(...)`. Make
the value a function parameter or a config field with the production default,
and let the test that needs another value set it.

```rust
// GOOD
pub struct RetryConfig {
    pub max_retries: u32,
}

// BAD
#[cfg(not(feature = "test_features"))]
const MAX_RETRIES: u32 = 10;
#[cfg(feature = "test_features")]
const MAX_RETRIES: u32 = 2;
```

The same applies to checks. Do not turn off an assert in test builds. To test
the rejection path, build the invalid value in the test, for example by changing
a field after signing.

```rust
// GOOD: the test builds the invalid value.
let mut message = SignedMessage::new(data, &key);
message.data = other_data;
assert_eq!(message.verify(), Err(Error::InvalidSignature));

// BAD: the check is off in every test.
#[cfg(not(test))]
assert_eq!(key.public_key(), sender.public_key());
```

**Rationale:** A per-build value changes behavior for every test in the build,
not only for the test that needs it. Tests then run code that production does
not run, and a test can depend on the value without saying so. A parameter or
config field puts the value in the test that uses it. An assert that is off in
test builds is off for every test, not only for the tests that need to bypass
it.
