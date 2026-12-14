"""Testler için sahte Redis ve sahte Kafka producer."""


class FakeRedis:
    def __init__(self):
        self.store = {}   # key -> (value, ttl)
        self.set_calls = []

    def set(self, key, value, nx=False, ex=None):
        self.set_calls.append({"key": key, "nx": nx, "ex": ex})
        if nx and key in self.store:
            return None
        self.store[key] = (value, ex)
        return True

    def delete(self, key):
        return 1 if self.store.pop(key, None) is not None else 0


class FakeProducer:
    """produce() kaydı kuyruğa alır; poll/flush callback'leri çalıştırır."""

    def __init__(self, fail_ids=(), raise_on_produce_ids=(), leave_in_queue=0):
        self.fail_ids = set(fail_ids)
        self.raise_on_produce_ids = set(raise_on_produce_ids)
        self.leave_in_queue = leave_in_queue
        self.produced = []
        self._queue = []

    def produce(self, topic, value, on_delivery):
        if value["transaction_id"] in self.raise_on_produce_ids:
            raise BufferError("queue full")
        self.produced.append(value)
        self._queue.append((value, on_delivery))

    def _deliver_all(self):
        queue, self._queue = self._queue, []
        for value, cb in queue:
            if value["transaction_id"] in self.fail_ids:
                cb("boom", None)
            else:
                cb(None, object())

    def poll(self, timeout):
        self._deliver_all()
        return 0

    def flush(self, timeout=None):
        self._deliver_all()
        return self.leave_in_queue


class FakeMessage:
    """confluent_kafka.Message benzeri."""

    def __init__(self, offset, value=b"v", partition=0, ts_ms=1_765_000_000_000, error=None):
        self._offset, self._value, self._partition, self._ts, self._error = offset, value, partition, ts_ms, error

    def key(self): return None
    def value(self): return self._value
    def topic(self): return "nexus_transactions"
    def partition(self): return self._partition
    def offset(self): return self._offset
    def timestamp(self): return (1, self._ts)
    def error(self): return self._error


class FakeConsumer:
    """poll() mesajları sırayla verir, bitince None; commit çağrılarını olay listesine yazar."""

    def __init__(self, messages, events):
        self._messages = list(messages)
        self.events = events

    def poll(self, timeout):
        return self._messages.pop(0) if self._messages else None

    def commit(self, asynchronous=True):
        self.events.append("commit")
