# Webhook Outcome Lab

Replay synthetic order events locally and check the committed SQLite rows.
Start with one question. If the same create event arrives twice, does the
database contain exactly one order?

## Quickstart

Use Python 3.10+ with the standard library sqlite3 module and SQLite 3.24+
for UPSERT. No packages, credentials or running services are needed.
The default run needs two worker threads and a writable temporary directory.
For an in-memory check, run `python3 lab.py --scenario duplicate` inside the checkout.

From the parent of a checkout named `hookverdict`, run

```sh
cd hookverdict
python3 lab.py
```

The default fixture passes all five checks and exits 0.

```text
PASS correct/duplicate deliveries=2 orders=1
PASS correct/delayed deliveries=3 orders=1
PASS correct/out-of-order deliveries=2 orders=1
PASS correct/concurrent deliveries=2 orders=1
PASS correct/lost-ack deliveries=2 orders=1
```

Try the deliberate failure.

```sh
python3 lab.py --fixture buggy --scenario duplicate
```

Expect exit 1 and this trace.

```text
FAIL buggy/duplicate deliveries=2 orders=2
  +0s evt-1 order-1 v1 created
  +1s evt-1 order-1 v1 created
  SQL: SELECT order_id, version, status FROM orders ORDER BY rowid
  expected 1 row: [('order-1', 1, 'created')]
  actual 2 row(s): [('order-1', 1, 'created'), ('order-1', 1, 'created')]
```

Run the regression suite with `python3 -m unittest -v`. All 57 tests
should pass, including checks for the deliberate failures.

## From delivery to committed state

**HookVerdict checks what a local Python webhook handler commits to SQLite when events arrive twice or out of order.**

For example, Hookdeck records [delivery attempts](https://hookdeck.com/docs/events)
and can [retry failed deliveries](https://hookdeck.com/docs/retries). If an attempt
times out, model the retry locally with the same synthetic event ID. HookVerdict
can then check whether that second request changed the database. This demo
needs no Hookdeck account, connection or captured requests.

The [tiny order app](examples/order_app.py) receives four loopback POSTs.
A version 2 shipment arrives first, the same event arrives again, then the
older version 1 creation arrives. The fourth request reuses the shipment ID
with a changed status. The corrected handler returns HTTP 204 for the first
three requests and HTTP 409 for the conflict.

**Before** — run `python3 -m examples.order_app --before` from the checkout
root. The callback replaces both rows unconditionally. Expect exit 1.

```text
PASS first HTTP=204 writes=2/2 ledger=ok order=ok
FAIL duplicate HTTP=204 writes=2/0 ledger=ok order=ok
FAIL late HTTP=204 writes=2/1 ledger=ok order=mismatch
FAIL conflict HTTP=204 writes=2/0 ledger=mismatch order=mismatch
```

**After** — run `python3 -m examples.order_app`. Expect exit 0.

```text
PASS first HTTP=204 writes=2/2 ledger=ok order=ok
PASS duplicate HTTP=204 writes=0/0 ledger=ok order=ok
PASS late HTTP=204 writes=1/1 ledger=ok order=ok
PASS conflict HTTP=409 writes=0/0 ledger=ok order=ok
```

Writes are observed/expected SQLite row changes. A fresh connection checks
the original event snapshots and order after every response. The duplicate
and conflict both make zero writes. The late event gets a ledger entry while
the order stays shipped at version 2.

For CI, run either command from the checkout root.

```sh
python3 -m examples.order_app --json           # pass, exit 0
python3 -m examples.order_app --before --json  # assertion_failed, exit 1
```

Check `status` first, even on exit 1. The version 1 `order_summary` report uses the
lab's status names. Each entry in `results` gives the delivery (`scenario`),
`status`, `http_status`, `expected_http_status`, `writes`, `expected_writes`,
`ledger_ok` and `order_ok`. The faulty duplicate fails on writes alone.
The corrected conflict passes with HTTP 409. No event IDs, payloads,
headers or database rows appear in the summary. A `runtime_error` (exit 1)
includes a generic error and only completed checks. Invalid arguments
with `--json` return the lab's `input_error` (exit 2) without a `report` field.

### One-minute demo: catch drift behind HTTP 204

The [Hookdeck CLI](https://github.com/hookdeck/hookdeck-cli#readme) forwards
events to local servers and supports retries. HookVerdict complements that
workflow by comparing committed SQLite checks across synthetic runs.
The duplicate returns HTTP 204 both times, but the faulty handler writes twice.

From the checkout root in a POSIX shell, save a passing run, try the faulty
handler, then run the corrected handler again.

```sh
baseline=$(mktemp)
python3 -m examples.order_app --json > "$baseline"
python3 -m examples.order_app --before --baseline "$baseline" || test "$?" -eq 1
python3 -m examples.order_app --baseline "$baseline"           # exit 0
python3 -m examples.order_app --baseline "$baseline" --json    # CI
```

The first comparison includes `DRIFT duplicate writes 0 -> 2` and
`DRIFT late order_ok True -> False`. The corrected run prints `Current: pass`
and `MATCH`. The comparison covers HTTP status, SQLite write counts, and
whether the ledger and order match their expected snapshots. Two different
incorrect rows can produce the same mismatch verdict.

With `--baseline FILE --json`, the v1
`order_comparison` report includes current `results`, `current_status` and
`changes` with each changed scenario, field, baseline value and current value.
An empty list means a match. A runtime failure yields `null` for `changes`.
Only a passing match exits 0. Any change, including a fix, or a failing
current run exits 1. Review changes before saving a fresh baseline with
`--json` alone. Incomplete reports, changed expectations and comparison
reports are invalid baselines (exit 2).

### Tell a stale version from a wrong status

By default, both the late delivery and the conflict produce `order_ok=false`
with the faulty handler. Add `--field-checks` to see which checks changed.

```sh
baseline=$(mktemp)
python3 -m examples.order_app --field-checks --json > "$baseline"
python3 -m examples.order_app --field-checks --before --baseline "$baseline" || test "$?" -eq 1
python3 -m examples.order_app --field-checks --baseline "$baseline"
```

The faulty handler produces these field changes.

```text
DRIFT late order_version_ok True -> False
DRIFT late order_status_ok True -> False
DRIFT conflict order_status_ok True -> False
```

After the fix, the last command prints `Current: pass` and `MATCH`.
For CI, add `--json` to either comparison. The v2 checks expose only
booleans. `order_identity_ok` requires exactly one row with the expected
order ID. If that fails, both field checks are false because the row
cannot be verified. Different wrong values in the same field can still
look alike. Use `--field-checks` for both capture and comparison (v2),
or omit it from both (v1). Mixing versions exits 2.

### Adapt the order handler

To reuse the pattern, copy `check_ledger`, `initialize` and `receive` from the example with `import json`.
Create the tables once on a fresh database. For each validated snapshot,
use a transaction-enabled SQLite connection and acknowledge only after commit.

```python
event = {"event_id": "evt-2", "order_id": "order-1", "version": 2, "status": "shipped"}
with db:
    decision = receive(db, event)
http_status = 409 if decision == "conflict" else 204
```

The ledger insert and order update roll back together, so an unsuccessful
order write leaves the event eligible for retry. The temporary ledger stores
each synthetic event as sorted-key JSON. Reordered keys count as an identical
retry. Any changed field under the same ID conflicts with the original receipt,
even if the new payload matches the current order. This example assumes
complete snapshots and increasing versions per order. It creates a fresh
database each run and does not migrate older ID-only ledgers.

**Using an older synthetic database?** Call `check_ledger(db)` before starting
the receiver. If the events table contains only `event_id`, the preflight
raises `RuntimeError` without changing the database. The current order cannot
reliably reconstruct an earlier event payload. Keep the old file and run
`python3 -m examples.order_app` from the checkout root for a fresh temporary
demo. No file replacement or migration is needed.

## Compare scenarios without printing event data

Run `python3 lab.py --table` for the correct fixture. To see a failing
comparison, run `python3 lab.py --table --fixture buggy` (exit 1).

```text
FIXTURE   SCENARIO      EXPECTED  OBSERVED  RESULT  DETAIL
buggy     duplicate            1         2  FAIL    row count
buggy     delayed              1         2  FAIL    row count
buggy     out-of-order         1         1  FAIL    version, status
buggy     concurrent           1         2  FAIL    row count
buggy     lost-ack             1         2  FAIL    row count
```

EXPECTED and OBSERVED count committed rows. The out-of-order case has the
right count but fails because two fields differ. A dash under OBSERVED means
the state was unavailable. DETAIL shows field names or a short reason.
The table omits payload values, identifiers, paths and raw errors.

Use `--scenario` to select a built-in case or try
`python3 lab.py --table --file examples/return.json`. Choose either `--table`
or `--json`. Exit codes stay the same.

## Schedules

Select a row with `--scenario NAME` or run all with `--scenario all`.
Use `--fixture correct` (default) or `--fixture buggy`. Use each of `--fixture` and
`--scenario` at most once. Repeating either option exits 2 before replay,
even when both values match. The CLI reports every selected outcome and exits 1 for any mismatch
or database or temporary storage error. Invalid arguments exit 2.

| Name | Deliveries in virtual seconds | Expected single row | Buggy outcome |
| --- | --- | --- | --- |
| duplicate | 0 create, 1 same create | v1 created | Two created rows |
| delayed | 0 create, 5 ship, 3600 retry create | v2 shipped | Shipped row plus another created row |
| out-of-order | 0 ship, 5 create | v2 shipped | One stale v1 created row |
| concurrent | 0 two workers deliver the same create | v1 created | Two created rows |
| lost-ack | 0 create commits, 30 identical retry | v1 created, zero retry writes | Two created rows |

Run `python3 lab.py --scenario lost-ack` to simulate a lost acknowledgement.
The first connection commits and closes without acknowledging the event.
At virtual second 30 a new connection checks the committed row and replays
the same event. SQLite's `total_changes` must stay at zero on that connection,
so even replacing the row with identical values fails. A fresh reader checks
the final state. Add `--fixture buggy` to see the duplicate. The attempts
run sequentially against one temporary SQLite file in one Python process.

To test a worker restart, run
`python3 -m unittest -v test_lab.OutcomeTests.test_lost_ack_after_process_restart`.
Each delivery runs in a fresh Python interpreter. After each worker exits,
the test reopens the file and checks for exactly one committed order.
The first worker must change one row and the retry must change zero.

Run `python3 lab.py --scenario concurrent` to start two workers together on
separate connections to one temporary SQLite file. SQLite serializes writes.
Both workers must finish successfully before a fresh connection checks the
committed rows. The temporary directory is then removed.

Other scenarios use a fresh in-memory database. Each delivery commits separately.
The final query must match the full one-element list of expected tuples.
A count alone would miss the stale status in the last case.

In `order_service.py`, the correct handler uses a unique order ID and accepts
only higher versions. The buggy handler inserts every create and loses updates
when the order is absent. Event IDs identify retries in the trace. The correct
handler relies on order identity and version for idempotence.

## Custom scenario

Copy [examples/return.json](examples/return.json) to adapt a synthetic order.
Here an older shipment arrives twice after a return. The final status should
remain `returned`.

```sh
python3 lab.py --file examples/return.json
```

Expect `PASS correct/custom deliveries=4 orders=1`. Add `--fixture buggy`
to see the stale v2 shipment replace the v3 return (exit 1).

The CLI validates this UTF-8 JSON schema before opening SQLite.

| Object | Required fields |
| --- | --- |
| Root | `order_id` (label), `deliveries` (nonempty array of deliveries), `expected` (object) |
| Delivery | `at` (integer seconds ≥ 0), `id` (event label), `version` (integer ≥ 1), `status` (label) |
| Expected | `version` (integer ≥ 1), `status` (label) for the same order |

Labels use 1–64 ASCII letters, digits, dots, underscores or hyphens.
Integers are capped at 2^63 − 1. Version 1 represents creation.
Repeated IDs must preserve version and status. A version has one status.
Unknown, missing or duplicate fields and invalid values exit 2.
Use either `--file` or `--scenario`. Run each JSON file in a separate invocation.
Repeating `--file` exits 2 before any scenario runs.
Use only synthetic labels since failures
print the timeline. File scenarios run the same local handlers as the built-ins.

## JSON reports for CI

Run `python3 examples/ci_report.py` to try the [consumer used in CI](examples/ci_report.py).
It checks a pass and three intentional failures. The script exits 0 only when
the reports and CLI exit codes agree with the expected outcomes. To simulate
a storage failure, one child process uses a regular file as its temporary
directory. To adapt it, use `code, report = run_report("--file", "examples/return.json")`
in the script. The helper adds `--json` and resolves paths from the checkout
root. Inspect both values before failing your job.

Add `--json` to write one JSON report to stdout. Help stays in plain text.
Default results and exit codes are unchanged. For a deliberate assertion failure, run

```sh
python3 lab.py --json --file examples/return.json --fixture buggy
```

Expect exit 1 and `status` equal to `assertion_failed`. In `results[0]`,
`expected[0].status` is `returned` and `committed[0].status` is `shipped`.

| Top-level status | Exit | Meaning |
| --- | --- | --- |
| `pass` | 0 | Every check passed |
| `assertion_failed` | 1 | A row or checkpoint differed |
| `runtime_error` | 1 | A replay failed, including storage errors |
| `input_error` | 2 | Invalid arguments or scenario file |

Version 1 includes `version`, `status`, `results` and `error`. Valid runs
include `fixture` and one result per scenario in execution order. Runtime
errors take precedence over assertion failures. Input errors have an empty
results array and a top-level error with `type` and `message`. With `--json`,
misspelled options and missing values also return `input_error` without
echoing the supplied arguments. Use `--help` to check the syntax.

Unicode filenames work with `--file` and report the scenario as `custom`.
JSON diagnostics omit local paths for scenario loading failures and
temporary storage filesystem errors. Rerun without `--json` for local path details. Reports still include
synthetic event labels and order data.

Each result includes `scenario`, `status`, `expected`, `committed`, `schedule`
and `error`. Rows are arrays of objects with `order_id`, `version` and `status`.
An empty array means no rows were observed. A null `committed` means the
state was unavailable. The schedule lists planned deliveries with `at`,
`event_id` and the order fields. Runtime and checkpoint errors include
`type` and `message`. A lost-ack checkpoint violation also reports
`checkpoint` and `retry_writes` (null before retry). Check the status even
when rows match, since an identical rewrite can fail the write-count check.

## Same event ID, different amount

Run `python3 -m examples.id_conflict` to try a separate, opt-in
[SQLite policy check](examples/id_conflict.py). Each case sends two synthetic
requests directly to a Python function. Both start with `evt-1` for 1200 cents.

| Second request | Required decision | Committed amount | Retry writes |
| --- | --- | --- | --- |
| Same ID, 1200 cents | `duplicate` | 1200 | 0 |
| Same ID, 1500 cents | `conflict` | 1200 | 0 |

This example treats the original amount as immutable. It exits 1 if the
receiver silently labels a conflict as a duplicate, changes the stored amount,
or otherwise violates the table. To test your own local callback, pass it to
`check_policy(receiver)`. It receives a SQLite connection and a dictionary
with `event_id` and `amount_cents`. The supplied table is
`events(event_id TEXT PRIMARY KEY, amount_cents INTEGER NOT NULL)`.
Insert the first request and return `accepted`. In your CI script, use
`raise SystemExit(0 if check_policy(receiver) else 1)` to propagate failures.
The harness owns the transaction and checks each commit on a fresh connection.

To send the same requests through the local HTTP adapter, run
`python3 -m examples.id_conflict --loopback`. Each POST to `/events` uses a
disposable server on `127.0.0.1`. The adapter maps `accepted` to HTTP 201,
`duplicate` to 204 and `conflict` to 409. Both retries must still leave
1200 cents committed with zero writes. To test your own callback over HTTP,
use `check_policy(receiver, loopback=True)` with the same function as above.
The order CLI and its JSON schema remain separate from this example.

## Test your own local receiver

From the checkout root, run `python3 -m examples.local_receiver`.
Expect `PASS loopback/duplicate deliveries=2 orders=1`.

The [example](examples/local_receiver.py) posts the same synthetic order twice
to a disposable HTTP server on an OS-assigned port at `127.0.0.1`. Each request
gets a separate SQLite transaction. After each HTTP 204 response a fresh
connection must find exactly one matching committed order. The check runs
both deliveries and reports each failed attempt. A retry that repairs a
missing first write still fails the check with exit code 1.

To try your own synchronous Python function, save this as `try_receiver.py`
in the checkout root and run `python3 try_receiver.py`.

```python
from examples.local_receiver import check_receiver
from my_receiver import receive

raise SystemExit(0 if check_receiver(receive) else 1)
```

Supply a trusted local `receive(db, payload)` that uses only the provided
SQLite connection. The adapter commits and closes it. The JSON dictionary
contains `event_id`, `order_id`, `version` and `status`. The empty `orders`
table has columns `order_id TEXT, version INTEGER, status TEXT` and permits
duplicates. This example covers sequential creates only. Keep the callback
free of external side effects.

## Limits

Snapshots describe one complete order with increasing versions. Equal versions
must carry identical data. In sequential scenarios, virtual seconds control order only, with ties in
declaration order. The CLI uses no network. The receiver example and its tests
require loopback sockets. There is no expiry, payment processing or real webhook input. Acknowledgement loss is simulated locally.
External side effects are outside scope.

MIT licensed. See [LICENSE](LICENSE).
