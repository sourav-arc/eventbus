import threading
import uuid
from typing import Any, Callable, Dict, List, Optional


Handler = Callable[[Any], None]


class Subscription:
    def __init__(self, id: str, event_type: str, bus: "EventBus"):
        self.id = id
        self.event_type = event_type
        self._bus = bus

    def unsubscribe(self) -> None:
        self._bus.unsubscribe(self)


class _Subscriber:
    def __init__(self, id: str, handler: Handler):
        self.id = id
        self.handler = handler


class EventBus:
    def __init__(self):
        self._lock = threading.Lock()
        self._subscribers: Dict[str, List[_Subscriber]] = {}
        self._shutdown = threading.Event()
        self._active_handlers = 0
        self._all_done = threading.Event()
        self._all_done.set()

    def subscribe(self, event_type: str, handler: Handler) -> Subscription:
        if handler is None:
            raise ValueError("handler must not be None")

        with self._lock:
            if self._shutdown.is_set():
                raise RuntimeError("eventbus is shut down")

            sub_id = str(uuid.uuid4())
            sub = _Subscriber(id=sub_id, handler=handler)

            if event_type not in self._subscribers:
                self._subscribers[event_type] = []
            self._subscribers[event_type].append(sub)

            return Subscription(id=sub_id, event_type=event_type, bus=self)

    def publish(self, event_type: str, event: Any) -> None:
        with self._lock:
            if self._shutdown.is_set():
                raise RuntimeError("eventbus is shut down")

            subs = list(self._subscribers.get(event_type, []))
            if not subs:
                return

            was_empty = self._active_handlers == 0
            self._active_handlers += len(subs)
            if was_empty:
                self._all_done.clear()

        for sub in subs:
            t = threading.Thread(target=self._run_handler, args=(sub.handler, event))
            t.daemon = True
            t.start()

    def _run_handler(self, handler: Handler, event: Any) -> None:
        try:
            handler(event)
        except Exception:
            pass
        finally:
            with self._lock:
                self._active_handlers -= 1
                if self._active_handlers == 0:
                    self._all_done.set()

    def unsubscribe(self, subscription: Subscription) -> None:
        with self._lock:
            if self._shutdown.is_set():
                raise RuntimeError("eventbus is shut down")

            subs = self._subscribers.get(subscription.event_type)
            if subs is None:
                raise ValueError(
                    f"no subscribers for event type "
                    f"'{subscription.event_type}'"
                )

            for i, s in enumerate(subs):
                if s.id == subscription.id:
                    self._subscribers[subscription.event_type].pop(i)
                    return

            raise ValueError(f"subscription '{subscription.id}' not found")

    def shutdown(self, timeout: Optional[float] = None) -> None:
        with self._lock:
            self._shutdown.set()

        self._all_done.wait(timeout=timeout)

        if self._active_handlers > 0:
            raise TimeoutError(
                f"shutdown timed out after {timeout}s, "
                f"{self._active_handlers} handler(s) still running"
            )
