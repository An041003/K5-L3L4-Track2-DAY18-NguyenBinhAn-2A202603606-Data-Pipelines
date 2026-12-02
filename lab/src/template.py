"""Day 18 reference implementation: LogiX-VN Zero-Key Data Pipelines.

AI-assisted study reference. Uses the unmodified upstream pipeline_engine.
Review and independently verify before using any part in your own work.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable, KafkaMessage, LocalKafkaBroker, LocalSchemaRegistry,
    SimulatedCrashError, SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """M1: contrast snapshot polling against WAL history."""
    path = Path(seed_path) if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    seed = json.loads(path.read_text(encoding="utf-8"))
    db = SourceDatabase()
    slot = "logix_m1_slot"
    db.create_replication_slot(slot, start_lsn=0)
    for row in seed:
        db.insert_shipment(row)
    base_ts = max((int(row.get("updated_at_ms", 0)) for row in seed), default=0)
    for i, status in enumerate(("IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"), 1):
        db.update_shipment_status(hop_shipment_id, status, base_ts + i * 1000)
    db.hard_delete_shipment(delete_shipment_id, base_ts + 4000)
    batch = db.extract_nightly_batch(since_ts_ms=0)
    batch_ids = [row["shipment_id"] for row in batch]
    events = db.read_cdc_events(slot, include_tombstones=True, advance_slot=True)
    deletes, tombstones, statuses = [], [], []
    for event in events:
        key, value = event["key"], event["value"]
        if value is None:
            if key == delete_shipment_id:
                tombstones.append(event)
            continue
        if key == delete_shipment_id and value["op"] == "d":
            deletes.append(event)
        if key == hop_shipment_id and value.get("after") is not None:
            statuses.append(value["after"]["status"])
    return {
        "batch_shipment_ids": batch_ids,
        "batch_saw_delete": delete_shipment_id in batch_ids,
        "batch_saw_intermediate_failed": any(
            row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
            for row in batch
        ),
        "cdc_delete_events": deletes,
        "tombstone_events": tombstones,
        "cdc_hop_statuses": statuses,
    }


def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """M2: commit order and outbox together; propagate transaction failure."""
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated mid-transaction failure")
        db.insert_outbox_event({
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": order,
        })
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """M2: route by aggregate type and partition by aggregate ID."""
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return broker.produce(
        topic=f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}",
        key=str(outbox_record["aggregateid"]),
        value=payload,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """M3: apply sink changes before acknowledging offsets (at-least-once)."""
    processed = 0
    next_offsets: Dict[int, int] = {}
    for message in broker.poll_ordered_by_lsn(topic, group_id):
        value = message.value
        if value is not None:
            op = value["op"]
            lsn = int(value["lsn"])
            if op in ("c", "u", "r"):
                row = value["after"]
                args = (row["shipment_id"], row["depot_id"], row["cod_amount_vnd"], row["status"], lsn)
                if sink.mode == "merge":
                    sink.upsert_shipment(*args)
                else:
                    sink.append_shipment(*args)
            elif op == "d" and sink.mode == "merge":
                sink.delete_shipment(message.key, lsn)
        # Tombstones also consume an offset, even though no row is written.
        next_offsets[message.partition] = max(next_offsets.get(message.partition, 0), message.offset + 1)
        processed += 1
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(f"Simulated crash after {processed} messages")
    # Do not commit in finally: a crash must leave the batch replayable.
    for partition, offset in next_offsets.items():
        broker.commit_offset(topic, group_id, partition, offset)
    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """M3: four independent controls; compute metrics from actual sink rows."""
    path = Path(events_path) if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    events = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    topic, group = "logix.public.cod_shipments", "logix-cod-consumer"

    def run(mode: str, crash: Optional[int]) -> tuple:
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for event in events:
            broker.produce(topic, key=event["key"], value=event["value"])
        sink = CodSinkTable(mode=mode)
        try:
            consume_batch_with_sink(broker, topic, group, sink, crash_after_n=crash)
        except SimulatedCrashError:
            # Retain broker, group and sink state across restart.
            consume_batch_with_sink(broker, topic, group, sink)
        return sink.row_count(), sink.total_cod_vnd(), sink.sha256_checksum()

    golden = run("merge", None)
    merge = run("merge", crash_after_n)
    baseline = run("append", None)
    append = run("append", crash_after_n)
    return {
        "golden_count": golden[0], "golden_total_cod_vnd": golden[1], "golden_sha256": golden[2],
        "merge_count": merge[0], "merge_total_cod_vnd": merge[1], "merge_sha256": merge[2],
        "merge_matches_golden": merge == golden,
        "append_count": append[0], "append_total_cod_vnd": append[1], "append_sha256": append[2],
        "append_corrupted": append != golden,
        "append_baseline_count": baseline[0], "append_baseline_total_cod_vnd": baseline[1],
        "append_baseline_sha256": baseline[2], "replay_extra_rows": append[0] - baseline[0],
    }


def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """M4: detect pinned WAL and exercise heartbeat and slot cleanup."""
    db = SourceDatabase()
    slot = "logix_cod_slot"
    db.create_replication_slot(slot, start_lsn=0)
    db.pause_connector(slot)
    db.write_noise_events(count=noise_writes, bytes_each=4096)
    lag = db.get_slot_lag_bytes(slot)
    db.resume_connector(slot)
    db.emit_heartbeat(slot)
    recovered = db.get_slot_lag_bytes(slot)
    db.drop_replication_slot(slot)
    db.reclaim_wal()
    return {
        "lag_while_paused_bytes": lag,
        "alert_triggered": lag > wal_alert_threshold_bytes,
        "lag_after_heartbeat_bytes": recovered,
        "retained_wal_after_drop_bytes": db.total_retained_wal_bytes(),
    }


def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """M5: simplified backward compatibility; reject before registration."""
    previous = registry.get_latest_schema(subject)
    breaking_fields: List[str] = []
    reasons: List[str] = []
    if previous is not None:
        old = {field["name"]: field for field in previous["fields"]}
        for field in candidate_schema["fields"]:
            name = field["name"]
            if name not in old:
                if field.get("required", True) and "default" not in field:
                    breaking_fields.append(name)
                    reasons.append(f"{name}: new required field without default")
            elif old[name]["type"] != field["type"]:
                breaking_fields.append(name)
                reasons.append(f"{name}: type changed from {old[name]['type']} to {field['type']}")
    compatible = not breaking_fields
    version = registry.register_raw(subject, candidate_schema) if compatible else None
    return {"compatible": compatible, "registered_version": version,
            "breaking_fields": breaking_fields, "reasons": reasons}


def main() -> None:
    """Run actual drills, printing measured results rather than fixed values."""
    print("=== LAB 18 Smoke Run (Reference Implementation) ===")
    print("[M1 Delete Visibility]", json.dumps(run_delete_visibility_drill(), ensure_ascii=False))
    db = SourceDatabase()
    committed = write_order_and_outbox_atomic(
        db, {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic] committed={committed}")
    print("[M3 Crash & Replay]", json.dumps(run_crash_and_replay_proof(), ensure_ascii=False))
    print("[M4 Slot Hygiene]", json.dumps(run_slot_hygiene_drill(), ensure_ascii=False))
    schemas = json.loads((RAW_DATA_DIR / "schema_versions.json").read_text(encoding="utf-8"))
    registry = LocalSchemaRegistry(compatibility="BACKWARD")
    for key in ("v1_baseline", "v2_additive_with_default", "v3_breaking_required_no_default", "v4_breaking_type_change"):
        print(f"[M5 {key}]", json.dumps(check_schema_evolution_backward(registry, schemas["subject"], schemas[key]), ensure_ascii=False))


if __name__ == "__main__":
    main()
