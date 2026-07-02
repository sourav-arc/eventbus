import threading
import time

import pytest

from eventbus import EventBus, Subscription


class TestSubscribeAndPublish:
    def test_basic_publish_receives_event(self):
        bus = EventBus()
        received = []

        bus.subscribe("test", lambda e: received.append(e))
        bus.publish("test", "hello")

        time.sleep(0.05)
        assert received == ["hello"]

    def test_multiple_subscribers_same_event(self):
        bus = EventBus()
        results = []
        lock = threading.Lock()

        def make_collector(label):
            def handler(e):
                with lock:
                    results.append(f"{label}:{e}")
            return handler

        bus.subscribe("ev", make_collector("A"))
        bus.subscribe("ev", make_collector("B"))
        bus.publish("ev", "x")

        time.sleep(0.05)
        assert sorted(results) == ["A:x", "B:x"]

    def test_subscriber_only_gets_its_event_type(self):
        bus = EventBus()
        received = []

        bus.subscribe("type_a", lambda e: received.append(e))
        bus.publish("type_b", "data")
        time.sleep(0.05)

        assert received == []

    def test_single_subscriber_multiple_event_types(self):
        bus = EventBus()
        received = []

        bus.subscribe("a", lambda e: received.append(e))
        bus.subscribe("b", lambda e: received.append(e))
        bus.publish("a", 1)
        bus.publish("b", 2)

        time.sleep(0.05)
        assert sorted(received) == [1, 2]


class TestPublishNoSubscribers:
    def test_publish_with_no_subscribers_is_noop(self):
        bus = EventBus()
        bus.publish("anything", "data")


class TestUnsubscribe:
    def test_unsubscribed_handler_no_longer_invoked(self):
        bus = EventBus()
        count = 0
        lock = threading.Lock()

        def handler(e):
            nonlocal count
            with lock:
                count += 1

        sub = bus.subscribe("t", handler)
        bus.publish("t", 1)
        time.sleep(0.05)

        sub.unsubscribe()
        bus.publish("t", 2)
        time.sleep(0.05)

        with lock:
            assert count == 1

    def test_unsubscribe_unknown_subscription_raises(self):
        bus = EventBus()
        bus.subscribe("x", lambda e: None)
        sub = Subscription(id="ghost", event_type="x", bus=bus)

        with pytest.raises(ValueError, match="not found"):
            sub.unsubscribe()

    def test_unsubscribe_unknown_event_type_raises(self):
        bus = EventBus()
        sub = Subscription(id="x", event_type="nonexistent", bus=bus)

        with pytest.raises(ValueError, match="no subscribers"):
            sub.unsubscribe()


class TestShutdown:
    def test_no_new_subscriptions_after_shutdown(self):
        bus = EventBus()
        bus.shutdown()

        with pytest.raises(RuntimeError, match="shut down"):
            bus.subscribe("t", lambda e: None)

    def test_no_new_publishes_after_shutdown(self):
        bus = EventBus()
        bus.shutdown()

        with pytest.raises(RuntimeError, match="shut down"):
            bus.publish("t", "data")

    def test_no_unsubscribe_after_shutdown(self):
        bus = EventBus()
        sub = bus.subscribe("t", lambda e: None)
        bus.shutdown()

        with pytest.raises(RuntimeError, match="shut down"):
            sub.unsubscribe()

    def test_shutdown_waits_for_inflight_handlers(self):
        bus = EventBus()
        started = threading.Event()
        finished = threading.Event()

        def slow_handler(e):
            started.set()
            time.sleep(0.2)
            finished.set()

        bus.subscribe("slow", slow_handler)
        bus.publish("slow", "data")
        started.wait()

        t0 = time.time()
        bus.shutdown(timeout=5)
        elapsed = time.time() - t0

        assert finished.is_set()
        assert elapsed >= 0.15

    def test_shutdown_idempotent(self):
        bus = EventBus()
        bus.shutdown()
        bus.shutdown()

    def test_shutdown_timeout_raises(self):
        bus = EventBus()

        def never_finish(e):
            time.sleep(10)

        bus.subscribe("hang", never_finish)
        bus.publish("hang", "data")

        with pytest.raises(TimeoutError, match="timed out"):
            bus.shutdown(timeout=0.05)


class TestConcurrency:
    def test_concurrent_publishers(self):
        bus = EventBus()
        received = set()
        lock = threading.Lock()

        def collector(e):
            with lock:
                received.add(e)

        bus.subscribe("conc", collector)

        def publish_range(start, end):
            for i in range(start, end):
                bus.publish("conc", i)

        threads = [
            threading.Thread(target=publish_range, args=(0, 50)),
            threading.Thread(target=publish_range, args=(50, 100)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        bus.shutdown(timeout=5)
        assert received == set(range(100))

    def test_concurrent_subscribe_and_publish(self):
        bus = EventBus()
        results = []
        lock = threading.Lock()
        done = threading.Event()

        def publisher():
            for i in range(50):
                bus.publish("ev", i)
                time.sleep(0.001)

        def subscriber():
            for i in range(50, 100):
                bus.subscribe("ev", lambda e: None)
                time.sleep(0.001)
            done.set()

        t1 = threading.Thread(target=publisher)
        t2 = threading.Thread(target=subscriber)
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        bus.shutdown()

    def test_handler_exception_does_not_crash_bus(self):
        bus = EventBus()
        ok = []

        bus.subscribe("bad", lambda e: (_ for _ in ()).throw(ValueError("oops")))
        bus.subscribe("good", lambda e: ok.append("got it"))

        bus.publish("bad", 1)
        bus.publish("good", 2)

        time.sleep(0.05)
        assert ok == ["got it"]


class TestEdgeCases:
    def test_subscribe_none_handler_raises(self):
        bus = EventBus()
        with pytest.raises(ValueError, match="must not be None"):
            bus.subscribe("t", None)

    def test_very_rapid_publishes(self):
        bus = EventBus()
        count = 0
        lock = threading.Lock()

        def handler(e):
            nonlocal count
            with lock:
                count += 1

        bus.subscribe("rapid", handler)
        for i in range(100):
            bus.publish("rapid", i)

        bus.shutdown(timeout=5)
        with lock:
            assert count == 100
