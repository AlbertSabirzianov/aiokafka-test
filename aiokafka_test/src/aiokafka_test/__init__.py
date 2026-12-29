"""In-memory substitutes for selected aiokafka producer and consumer methods."""

import dataclasses
import asyncio
import contextlib
from collections import defaultdict

from aiokafka import AIOKafkaProducer, AIOKafkaConsumer, TopicPartition, ConsumerRecord


@dataclasses.dataclass
class KafkaMessage:
    """Arguments captured by one producer send, before any serialisation."""

    topic: str
    value: bytes | None = None
    key: bytes | None = None
    partition: int | None = None
    timestamp_ms: int | None = None
    headers: list[tuple[str, bytes]] | None = None


class MessageBroker:
    """Store sent messages by topic and keep a separate FIFO of consumer records.

    Sending a message does not make it available to a consumer. Use
    ``add_record`` to arrange the input that a consumer should see.
    """

    def __init__(self):
        """Create empty message storage and a consumer queue."""
        self.messages = defaultdict(list)
        self.consumer_records = asyncio.Queue()

    def topics(self) -> list[str]:
        """Return the keys in the sent-message mapping in insertion order."""
        return list(self.messages.keys())

    def add(self, kafka_message: KafkaMessage):
        """Append a sent message to the list for its topic."""
        self.messages[kafka_message.topic].append(kafka_message)

    def reset(self):
        """Replace the message mapping and consumer queue with empty ones."""
        self.messages = defaultdict(list)
        self.consumer_records = asyncio.Queue()

    async def add_record(self, consumer_record: ConsumerRecord):
        """Enqueue a record for the next consumer reads, without sending it."""
        await self.consumer_records.put(consumer_record)


message_broker = MessageBroker()


async def mock_send(self, topic, value=None, key=None, partition=None, timestamp=None, headers=None):
    """Capture a send and return a completed future whose result is None."""
    message_broker.add(KafkaMessage(topic, value, key, partition, timestamp, headers))
    future = asyncio.Future()
    future.set_result(None)
    return future


async def mock_getone(self, *partitions):
    """Wait for a queued record, optionally restricted to topic partitions.

    Records outside the requested partitions are removed from the queue,
    not saved for a subsequent read.
    """
    assert all(isinstance(k, TopicPartition) for k in partitions)
    _record = None
    while _record is None:
        _record: ConsumerRecord = await message_broker.consumer_records.get()
        if partitions and TopicPartition(topic=_record.topic, partition=_record.partition) not in partitions:
            _record = None
    return _record


async def mock_start(*args, **kwargs):
    """Allow a producer or consumer to start without connecting to Kafka."""
    pass


@contextlib.contextmanager
def aiokafka_test_context():
    """Patch aiokafka during a synchronous ``with`` block and yield the broker.

    The patches affect all instances of AIOKafkaProducer and AIOKafkaConsumer.
    On exit the original methods are restored and the shared broker is reset,
    even if the body raises an exception.

    >>> with aiokafka_test_context() as broker:
    ...     broker.add(KafkaMessage("orders", value=b"placed"))
    ...     broker.topics()
    ...     broker.messages["orders"][0].value
    ...     broker.consumer_records.empty()
    ['orders']
    b'placed'
    True
    >>> broker.topics()
    []
    """
    try:
        ## Produser
        _original_send = AIOKafkaProducer.send
        _original_start = AIOKafkaProducer.start
        AIOKafkaProducer.send = mock_send
        AIOKafkaProducer.start = mock_start

        ## Consumer
        _original_consumer_start = AIOKafkaConsumer.start
        _original_consumer_get_one = AIOKafkaConsumer.getone
        AIOKafkaConsumer.start = mock_start
        AIOKafkaConsumer.getone = mock_getone
        yield message_broker
    finally:
        message_broker.reset()

        ## Produser
        AIOKafkaProducer.send = _original_send
        AIOKafkaProducer.start = _original_start

        ## Consumer
        AIOKafkaConsumer.start = _original_consumer_start
        AIOKafkaConsumer.getone = _original_consumer_get_one

