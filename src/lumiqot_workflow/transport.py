import asyncio
import logging
import os
import socket
import time
from urllib.parse import urlsplit
from uuid import uuid4

import nats
from nats.errors import Error, TimeoutError
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy
from nats.js.errors import NotFoundError

from ._logging import elapsed_ms
from .model import FILTER

LOG = logging.getLogger(__name__)
OWNER_KEY = "lumiqot-workflow-db"


async def bind(workflow, db, js):
    with db:
        db.execute("INSERT OR IGNORE INTO settings VALUES ('consumer_owner', ?)", (uuid4().hex,))
    owner = db.execute("SELECT value FROM settings WHERE key='consumer_owner'").fetchone()[0]
    saved = db.execute("SELECT value FROM settings WHERE key='consumer'").fetchone()
    try:
        info = await js.consumer_info(workflow.stream, workflow.name)
    except NotFoundError:
        if saved:
            raise RuntimeError("durable consumer deleted; reconcile before resuming") from None
        info = await js.add_consumer(workflow.stream, config=ConsumerConfig(
            durable_name=workflow.name, filter_subject=FILTER, ack_policy=AckPolicy.EXPLICIT,
            deliver_policy=DeliverPolicy.NEW, ack_wait=60, max_ack_pending=1,
            metadata={OWNER_KEY: owner},
        ))
    config = info.config
    if (config.metadata or {}).get(OWNER_KEY) != owner:
        raise RuntimeError("durable consumer belongs to a different database")
    if (config.filter_subject != FILTER or config.ack_policy != AckPolicy.EXPLICIT
            or config.deliver_policy != DeliverPolicy.NEW or config.deliver_subject
            or config.max_ack_pending != 1 or config.max_deliver != -1):
        raise RuntimeError("unexpected durable consumer configuration")
    generation = info.created.isoformat()
    if saved and generation != saved[0]:
        raise RuntimeError("durable consumer replaced; reconcile before resuming")
    with db:
        db.execute("INSERT OR IGNORE INTO settings VALUES ('consumer', ?)", (generation,))
    return await js.pull_subscribe_bind(stream=workflow.stream, consumer=workflow.name)


async def _work(workflow, db):
    job = asyncio.create_task(asyncio.to_thread(workflow._step, db))
    try:
        await asyncio.shield(job)
    except asyncio.CancelledError:
        await job
        raise


def nats_settings():
    url, token = os.environ.get("NATS_URL"), os.environ.get("NATS_TOKEN")
    error = "set NATS_URL without credentials and provide NATS_TOKEN"
    try:
        parsed = urlsplit(url or "")
        port = parsed.port
    except ValueError:
        raise ValueError(error) from None
    if (parsed.scheme not in ("nats", "tls") or not parsed.hostname or port == 0
            or parsed.username is not None or parsed.password is not None
            or parsed.query or parsed.fragment or not token or not token.strip()
            or any(character.isspace() for character in url)):
        raise ValueError(error)
    return url, token



def notify_systemd_ready():
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notifier:
        notifier.sendto(b"READY=1", address)

async def serve(workflow, db, stop):
    url, token = nats_settings()
    fields = workflow._log_fields(stream=workflow.stream)
    start = time.monotonic()

    async def report_error(_error):
        LOG.warning("nats_connection_error", extra=fields)

    try:
        nc = await nats.connect(url, token=token, connect_timeout=3,
                                max_reconnect_attempts=5, error_cb=report_error)
    except (Error, OSError, ValueError):
        raise RuntimeError("NATS connection failed") from None
    try:
        sub = await bind(workflow, db, nc.jetstream())
        if workflow._notify_systemd:
            notify_systemd_ready()
        LOG.info("jetstream_consumer_ready", extra={**fields, "duration_ms": elapsed_ms(start)})
        while stop is None or not stop.is_set():
            await _work(workflow, db)
            delivery_fields = fields
            operation = "fetch"
            try:
                messages = await sub.fetch(1, timeout=1)
                for msg in messages:
                    delivery_fields = {**fields, **workflow._receive(db, msg.subject, msg.data)}
                    operation = "ack"
                    ack_start = time.monotonic()
                    await msg.ack_sync(timeout=5)
                    LOG.debug("event_acknowledged", extra={
                        **delivery_fields, "duration_ms": elapsed_ms(ack_start),
                    })
            except TimeoutError:
                if nc.is_closed:
                    raise RuntimeError("NATS connection closed") from None
                if operation == "ack":
                    LOG.warning("jetstream_delivery_interrupted", extra={
                        **delivery_fields, "operation": operation, "reason": "timeout",
                        "duration_ms": elapsed_ms(ack_start), "will_retry": True,
                    })
            except Error:
                if nc.is_closed:
                    raise RuntimeError("NATS connection closed") from None
                LOG.warning("jetstream_delivery_interrupted", extra={
                    **delivery_fields, "operation": operation, "reason": "nats_error",
                    "will_retry": True,
                })
                await asyncio.sleep(1)
    except Error:
        raise RuntimeError("JetStream operation failed") from None
    finally:
        await nc.close()
