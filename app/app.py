"""Kafka Multi-DC PoC workload: producer/consumer that propagates W3C trace context via Kafka headers.

MM2 copies record headers, so one trace links: producer(dcX) -> consumer(dcX) and -> consumer(other DC).
Logs are JSON on stdout (collected by Alloy -> Loki) and carry trace_id for log<->trace correlation.
"""
import json
import os
import signal
import time
import uuid

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind

ROLE = os.environ["ROLE"]
DC = os.environ["DC"]
BOOTSTRAP = os.environ["BOOTSTRAP"]
SERVICE = os.environ.get("SERVICE_NAME", f"order-{ROLE}-{DC}")

provider = TracerProvider(resource=Resource.create({"service.name": SERVICE, "dc": DC}))
provider.add_span_processor(
    BatchSpanProcessor(OTLPSpanExporter(endpoint=os.environ.get("OTLP_ENDPOINT", "http://alloy:4317"), insecure=True))
)
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("kafka-multi-dc-poc")
running = True


def log(**fields):
    print(json.dumps({"service": SERVICE, **fields}), flush=True)


def trace_id(span):
    return format(span.get_span_context().trace_id, "032x")


def stop(*_):
    global running
    running = False


def run_producer():
    conf = {
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        "message.timeout.ms": 30000,
    }
    interval = 1 / float(os.environ.get("RATE", "20"))
    # order_id -> (key, value, headers, trace_id); entries leave only on a delivery report.
    # On a fatal idempotence error librdkafka drops its queue without reports, so we resend these.
    pending = {}
    fatal = []

    def on_error(err):
        if err.fatal():
            fatal.append(err)

    def on_delivery(err, _msg, oid):
        _key, _value, _headers, tid = pending.pop(oid, (None, None, None, None))
        if err:
            log(level="error", event="produce_failed", error=str(err), order_id=oid, trace_id=tid)
        else:
            log(level="info", event="acked", order_id=oid, trace_id=tid)

    def send(p, oid, key, value, headers):
        p.produce("orders", key=key, value=value, headers=headers,
                  on_delivery=lambda err, msg, oid=oid: on_delivery(err, msg, oid))

    p = Producer({**conf, "error_cb": on_error})
    n = 0
    while running:
        if fatal:
            # shortcut: in-memory resend (at-least-once, consumers dedupe by order_id); a real service would use an outbox table
            log(level="error", event="producer_fatal", error=str(fatal[0]), pending=len(pending))
            fatal.clear()
            p = Producer({**conf, "error_cb": on_error})
            for oid, (key, value, headers, _tid) in list(pending.items()):
                send(p, oid, key, value, headers)
            log(level="info", event="producer_recreated", resent=len(pending))
        n += 1
        with tracer.start_as_current_span("orders publish", kind=SpanKind.PRODUCER) as span:
            headers = {}
            propagate.inject(headers)
            tid = trace_id(span)
            order = {"order_id": str(uuid.uuid4()), "origin_dc": DC, "user": f"user-{n % 100}", "created_at": time.time()}
            key, value, hdrs = order["user"], json.dumps(order), list(headers.items())
            pending[order["order_id"]] = (key, value, hdrs, tid)
            try:
                send(p, order["order_id"], key, value, hdrs)
                log(level="info", event="produced", order_id=order["order_id"], trace_id=tid)
            except BufferError:  # local queue full: brokers unreachable for a while
                pending.pop(order["order_id"])
                log(level="error", event="produce_failed", error="local queue full", order_id=order["order_id"], trace_id=tid)
                p.poll(1)
            except KafkaException as e:  # fatal raised on produce(): handled at top of the loop
                err = e.args[0]
                if not (err.fatal() or err.code() == KafkaError._FATAL):  # produce() wraps it as _FATAL without the flag
                    raise
                fatal.append(err)
                log(level="error", event="produce_rejected_fatal", order_id=order["order_id"], trace_id=tid)
        try:
            p.poll(0)
        except KafkaException as e:  # fatal errors also surface from poll()
            if not e.args[0].fatal():
                raise
            fatal.append(e.args[0])
        time.sleep(interval)
    p.flush(10)


def run_consumer():
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": os.environ.get("GROUP", f"order-processor-{DC}"),
        "auto.offset.reset": "earliest",
        "topic.metadata.refresh.interval.ms": 10000,  # pick up MM2-created remote topics quickly
    })
    # local topic + remote replica of the other DC (Active-Active aggregate pattern)
    c.subscribe([os.environ.get("TOPIC_PATTERN", r"^(dc[12]\.)?orders$")])
    while running:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log(level="error", event="consume_error", error=str(msg.error()))
            continue
        carrier = {k: v.decode() for k, v in (msg.headers() or []) if v is not None}
        with tracer.start_as_current_span("orders process", context=propagate.extract(carrier), kind=SpanKind.CONSUMER) as span:
            order = json.loads(msg.value())
            span.set_attribute("messaging.destination.name", msg.topic())
            log(level="info", event="consumed", topic=msg.topic(), partition=msg.partition(), offset=msg.offset(),
                order_id=order["order_id"], origin_dc=order["origin_dc"],
                latency_ms=round((time.time() - order["created_at"]) * 1000, 1), trace_id=trace_id(span))
    c.close()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    {"producer": run_producer, "consumer": run_consumer}[ROLE]()
    provider.shutdown()
