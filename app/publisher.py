# publisher.py
import json
import asyncio
from typing import Optional
import aio_pika
from aio_pika.abc import AbstractRobustConnection, AbstractRobustChannel, AbstractExchange
import os


EXCHANGE_NAME = "fpns"
ROUTING_KEY = "jobs.created"
QUEUE_NAME = "fpns.jobs"  

class JobPublisher:
    def __init__(self, url: str):
        self.url = url
        self._conn: Optional[AbstractRobustConnection] = None
        self._ch: Optional[AbstractRobustChannel] = None
        self._ex: Optional[AbstractExchange] = None

    async def connect(self):
        # Robust connection auto-recovers on network hiccups
        self._conn = await aio_pika.connect_robust(self.url)
        self._ch = await self._conn.channel(publisher_confirms=True)
        await self._ch.set_qos(prefetch_count=50)

        # Durable direct exchange + durable queue bound to routing key
        self._ex = await self._ch.declare_exchange(EXCHANGE_NAME, aio_pika.ExchangeType.DIRECT, durable=True)
        queue = await self._ch.declare_queue(QUEUE_NAME, durable=True)
        await queue.bind(self._ex, ROUTING_KEY)

    async def close(self):
        try:
            if self._ch:
                await self._ch.close()
        finally:
            if self._conn:
                await self._conn.close()

    async def publish_job(self, payload: dict, retry: int = 3) -> None:
        """
        Publish with delivery_mode=2 (persistent) + confirms + basic retries.
        """
        assert self._ex is not None, "Publisher not connected"
        body = json.dumps(payload).encode("utf-8")
        message = aio_pika.Message(
            body=body,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            content_type="application/json",
        )

        last_exc = None
        for attempt in range(1, retry + 1):
            try:
                await self._ex.publish(message, routing_key=ROUTING_KEY, mandatory=True)
                # publisher_confirms will raise if broker didn’t ack
                return
            except Exception as e:
                last_exc = e
                await asyncio.sleep(0.2 * attempt)  # simple backoff
        raise last_exc
