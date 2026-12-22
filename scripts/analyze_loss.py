"""Compare producer acks with consumer receipts for one DC.

usage: python3 scripts/analyze_loss.py <producer.log> <consumer.log> <origin_dc> [topic]
  topic: "orders" for the local consumer, "dc1.orders" for the remote (MM2) copy.
"""
import json
import sys


def load(path):
    rows = []
    for line in open(path):
        if line.startswith("{"):
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return rows


prod_log, cons_log, dc = sys.argv[1:4]
topic = sys.argv[4] if len(sys.argv) > 4 else "orders"
P, C = load(prod_log), load(cons_log)
ev = lambda name: [r for r in P if r.get("event") == name]
acked = {r["order_id"] for r in ev("acked")}
failed = {r["order_id"] for r in ev("produce_failed")}
consumed = [r for r in C if r.get("event") == "consumed" and r.get("topic") == topic and r.get("origin_dc") == dc]
ids = [r["order_id"] for r in consumed]
lat = sorted(r["latency_ms"] for r in consumed) or [0]
print(f"enqueued={len(ev('produced'))} acked={len(acked)} failed={len(failed)} "
      f"fatal={len(ev('producer_fatal'))} resent={sum(r.get('resent', 0) for r in ev('producer_recreated'))}")
print(f"consumed={len(ids)} unique={len(set(ids))} duplicates={len(ids) - len(set(ids))}")
print(f"ACKED_BUT_NOT_CONSUMED={len(acked - set(ids))}  failed_but_consumed={len(failed & set(ids))}")
print(f"latency_ms p50={lat[len(lat) // 2]} p99={lat[int(len(lat) * .99)]} max={lat[-1]}")
