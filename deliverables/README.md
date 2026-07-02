# eventbus

A small in-process event bus for Python. Thread-safe, zero dependencies (standard library only), built for the Conseleo assignment.

The assignment suggested a Go interface, but allowed any language, so I went with Python and kept the API shape the same: subscribe, publish, unsubscribe, shutdown.

## Setup

There's nothing to install for the library itself — it's a single file. You only need pytest to run the tests:

```bash
python3 -m venv venv
source venv/bin/activate
pip install pytest
pytest test_eventbus.py -v
```

Requires Python 3.10+.

## Usage

```python
from eventbus import EventBus

bus = EventBus()

def on_order_placed(order):
    print(f"New order: {order}")

sub = bus.subscribe("order.placed", on_order_placed)

bus.publish("order.placed", {"id": 42})   # returns immediately, handler runs in background

sub.unsubscribe()

bus.shutdown(timeout=5)   # blocks until in-flight handlers finish (or raises TimeoutError)
```

`subscribe` returns a `Subscription` handle. You unsubscribe through the handle rather than by passing the handler back in — this way the same function can be subscribed more than once without ambiguity about which registration you're removing.

## Design

The whole thing is about 100 lines. Internally there are three pieces:

- a dict mapping event type → list of subscribers
- a single `threading.Lock` protecting all shared state
- a counter of in-flight handlers plus a `threading.Event`, which is what makes graceful shutdown possible

The one rule I stuck to throughout: **shared state is only ever touched while holding the lock, and user code (handlers) is never run while holding it.** `publish` copies the subscriber list under the lock, releases it, and then spawns one daemon thread per subscriber to invoke the handlers. That copy is doing a lot of work — it means a slow handler can't stall the bus, and it means someone unsubscribing mid-publish can't corrupt the iteration.

### Why a single lock and not a read-write lock?

Python's standard library doesn't ship an RWLock, and I didn't want to hand-roll one or pull in a dependency for this. More importantly, the lock is only held for microseconds at a time (a dict lookup, a list copy, a counter bump) — handlers run entirely outside it. For the stated workload (frequent publishes, rare subscription changes) contention on this lock is a non-issue. If profiling ever said otherwise, an RWLock or per-event-type locks would be the next step, and neither would change the public API.

### Why a thread per handler invocation?

It's the simplest model that gives you asynchronous delivery and handler isolation, and simplicity was explicitly the brief. The threads are daemons, so a hung handler can't keep the process alive. The obvious cost is that it doesn't scale to very high sustained throughput — see limitations below.

### Handler errors

A handler that raises doesn't affect other handlers or the bus itself; the exception is caught inside the handler's own thread. Right now it's dropped silently, which I'd be the first to admit is not production behavior — the honest next step is a logging call or a user-supplied error callback. I left it out to keep the surface minimal.

### Shutdown

Shutdown does three things, in order:

1. Takes the lock and sets a shutdown flag. Every public method checks this flag under the same lock, so once shutdown starts, no new work can slip in.
2. Releases the lock and waits for the in-flight handler count to drain to zero (this is what the `threading.Event` signals). Releasing the lock before waiting matters: the handlers need that lock to decrement the counter, so holding it here would deadlock.
3. If a timeout was given and handlers are still running when it expires, raises `TimeoutError`.

Shutdown is idempotent, but permanent — there's no restart. A dead bus stays dead.

## Guarantees

- **Thread-safe everywhere.** All public methods can be called concurrently from any thread.
- **Snapshot delivery.** A publish goes to exactly the subscribers registered at the moment of the publish. Corollary: if you unsubscribe while an event is in flight, you may still receive that one event. This is deliberate and I think it's the right trade — preventing it would mean blocking unsubscribe on handler completion, which invites deadlocks (imagine a handler unsubscribing itself).
- **At-most-once delivery.** No persistence, no retries. In-process only.
- **Handler isolation.** One handler raising has no effect on the others.
- **No ordering guarantees.** Each delivery runs on its own thread, so two events published back-to-back can be handled in either order. If a consumer needs FIFO, the fix is a queue per subscriber drained by a dedicated thread — noted below as future work.

## Limitations

Being upfront about the rough edges:

- **Unbounded thread creation.** There's no backpressure: a fast publisher with slow handlers will keep spawning threads. Fine for typical in-process use, wrong for 10k+ events/sec. A `ThreadPoolExecutor` or per-subscriber queues would bound this.
- **No ordering**, as above.
- **Silent handler errors**, as above.
- **Sync only.** No asyncio support; that's a genuinely different concurrency model, not a patch.


## Running the tests

```bash
pytest test_eventbus.py -v
```

The suite covers the basics (delivery, filtering by event type, multiple subscribers), the unsubscribe error paths, the full shutdown contract (rejects new work, waits for in-flight handlers, idempotent, times out correctly), and concurrency — two publisher threads firing 100 events with an exact-count assertion, plus subscribing while publishing. Where exact counts matter, the tests use `shutdown()` as a flush barrier instead of sleeping and hoping.
