"""LAB 18 — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Local implementations across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import sys
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    seed_path = seed_path if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    shipments = json.loads(seed_path.read_text(encoding="utf-8"))
    db = SourceDatabase()
    try:
        db.create_replication_slot("logix_m1_slot", start_lsn=0)
        for shipment in shipments:
            db.insert_shipment(shipment)
        for status, timestamp in (
            ("IN_TRANSIT", 1764661000000),
            ("DELIVERY_FAILED", 1764662000000),
            ("COD_COLLECTED", 1764663000000),
        ):
            db.update_shipment_status(hop_shipment_id, status, timestamp)
        db.hard_delete_shipment(delete_shipment_id, 1764664000000)
        batch_rows = db.extract_nightly_batch(since_ts_ms=0)
        cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True)
    finally:
        db.conn.close()

    batch_shipment_ids = [row["shipment_id"] for row in batch_rows]
    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": delete_shipment_id in batch_shipment_ids,
        "batch_saw_intermediate_failed": any(
            row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
            for row in batch_rows
        ),
        "cdc_delete_events": [
            event for event in cdc_events
            if event["key"] == delete_shipment_id
            and isinstance(event["value"], dict) and event["value"]["op"] == "d"
        ],
        "tombstone_events": [
            event for event in cdc_events
            if event["key"] == delete_shipment_id and event["value"] is None
        ],
        "cdc_hop_statuses": [
            event["value"]["after"]["status"] for event in cdc_events
            if event["key"] == hop_shipment_id
            and isinstance(event["value"], dict) and event["value"]["after"] is not None
        ],
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated failure between shipment and outbox writes")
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
    """Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return broker.produce(
        topic=f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}",
        key=str(outbox_record["aggregateid"]),
        value=payload,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    processed = 0
    max_offset_by_partition: Dict[int, int] = {}
    for message in broker.poll_ordered_by_lsn(topic, group_id):
        max_offset_by_partition[message.partition] = max(
            max_offset_by_partition.get(message.partition, -1), message.offset
        )
        # Tombstones still count as consumed messages and advance partition offsets.
        if message.value is not None:
            event = message.value
            op = event["op"]
            lsn = int(event["lsn"])
            if op in ("c", "u", "r"):
                row = event["after"]
                write = sink.upsert_shipment if sink.mode == "merge" else sink.append_shipment
                write(
                    shipment_id=row["shipment_id"],
                    depot_id=row["depot_id"],
                    cod_amount_vnd=row["cod_amount_vnd"],
                    status=row["status"],
                    lsn=lsn,
                )
            elif op == "d" and sink.mode == "merge":
                before = event.get("before") or {}
                sink.delete_shipment(before.get("shipment_id", message.key), lsn)

        processed += 1
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(f"Consumer crashed after {processed} messages before offset commit")

    # A failed batch leaves every offset unchanged so its writes can be replayed.
    for partition, highest_offset in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, partition, highest_offset + 1)
    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    events_path = events_path if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    with events_path.open(encoding="utf-8") as source:
        events = [json.loads(line) for line in source if line.strip()]

    def run_sink(mode: str, crash_at: Optional[int] = None) -> Dict[str, Any]:
        # Each control starts with a fresh broker, offsets, and sink.
        broker = LocalKafkaBroker()
        topic = "logix.public.cod_shipments"
        group_id = "lab18-proof"
        broker.create_topic(topic, num_partitions=6)
        for event in events:
            broker.produce(topic, key=event["key"], value=event["value"])
        sink = CodSinkTable(mode=mode)
        try:
            try:
                consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=crash_at)
            except SimulatedCrashError:
                consume_batch_with_sink(broker, topic, group_id, sink)
            return {
                "count": sink.row_count(),
                "total_cod_vnd": sink.total_cod_vnd(),
                "sha256": sink.sha256_checksum(),
            }
        finally:
            sink.conn.close()

    golden = run_sink("merge")
    merge = run_sink("merge", crash_after_n)
    append_baseline = run_sink("append")
    append = run_sink("append", crash_after_n)
    result = {
        f"{prefix}_{metric}": value
        for prefix, metrics in (
            ("golden", golden), ("merge", merge),
            ("append_baseline", append_baseline), ("append", append),
        )
        for metric, value in metrics.items()
    }
    result.update({
        "merge_matches_golden": merge == golden,
        "append_corrupted": append != golden,
        "replay_extra_rows": append["count"] - append_baseline["count"],
    })
    return result


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    db = SourceDatabase()
    slot_name = "logix_cod_slot"
    try:
        db.create_replication_slot(slot_name, start_lsn=0)
        db.pause_connector(slot_name)
        db.write_noise_events(count=noise_writes, bytes_each=4096)
        lag_paused = db.get_slot_lag_bytes(slot_name)
        db.resume_connector(slot_name)
        db.emit_heartbeat(slot_name)
        lag_after_heartbeat = db.get_slot_lag_bytes(slot_name)
        db.drop_replication_slot(slot_name)
        db.reclaim_wal()
        return {
            "lag_while_paused_bytes": lag_paused,
            "alert_triggered": lag_paused > wal_alert_threshold_bytes,
            "lag_after_heartbeat_bytes": lag_after_heartbeat,
            "retained_wal_after_drop_bytes": db.total_retained_wal_bytes(),
        }
    finally:
        db.conn.close()


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    previous = registry.get_latest_schema(subject)
    breaking_fields: List[str] = []
    reasons: List[str] = []
    if previous is not None:
        previous_fields = {field["name"]: field for field in previous["fields"]}
        for field in candidate_schema["fields"]:
            name = field["name"]
            if name not in previous_fields:
                if field.get("required", False) and "default" not in field:
                    breaking_fields.append(name)
                    reasons.append(f"New required field {name} has no default")
            elif field["type"] != previous_fields[name]["type"]:
                breaking_fields.append(name)
                reasons.append(
                    f"Field {name} changes type from {previous_fields[name]['type']} to {field['type']}"
                )
    compatible = not breaking_fields
    return {
        "compatible": compatible,
        "registered_version": registry.register_raw(subject, candidate_schema) if compatible else None,
        "breaking_fields": breaking_fields,
        "reasons": reasons,
    }


def collect_lab_evidence() -> Dict[str, Any]:
    """Run the five milestones and collect reproducible, measured evidence."""
    db = SourceDatabase()
    failed_db = SourceDatabase()
    try:
        order = {
            "shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG",
            "cod_amount_vnd": 100000, "status": "CREATED",
            "updated_at_ms": 1764665100000,
        }
        committed = write_order_and_outbox_atomic(db, order, event_id="evt-smoke-1")
        failure_raised = False
        try:
            write_order_and_outbox_atomic(
                failed_db, order, event_id="evt-smoke-fail", fail_after_order=True
            )
        except RuntimeError:
            failure_raised = True

        broker = LocalKafkaBroker()
        routed = route_outbox_event(broker, db.get_all_outbox_events()[0])
        m2 = {
            "committed": committed,
            "success_order_count": len(db.get_all_orders()),
            "success_outbox_count": len(db.get_all_outbox_events()),
            "failure_raised": failure_raised,
            "rollback_order_count": len(failed_db.get_all_orders()),
            "rollback_outbox_count": len(failed_db.get_all_outbox_events()),
            "routed_message": {
                "topic": routed.topic, "key": routed.key, "value": routed.value,
                "headers": routed.headers, "partition": routed.partition,
            },
        }
    finally:
        db.conn.close()
        failed_db.conn.close()

    schemas = json.loads((RAW_DATA_DIR / "schema_versions.json").read_text(encoding="utf-8"))
    registry = LocalSchemaRegistry(compatibility="BACKWARD")
    m5 = {
        name: check_schema_evolution_backward(registry, schemas["subject"], schemas[name])
        for name in (
            "v1_baseline", "v2_additive_with_default",
            "v3_breaking_required_no_default", "v4_breaking_type_change",
        )
    }
    m5["accepted_version_count"] = len(registry.get_all_versions(schemas["subject"]))

    root = Path(__file__).resolve().parents[2]
    measured_files = [Path(__file__).resolve(), root / "lab/config/FROZEN.sha256"]
    measured_files.extend(sorted(RAW_DATA_DIR.iterdir()))
    try:
        pytest_version = version("pytest")
    except PackageNotFoundError:
        pytest_version = None  # Smoke still works with the standard library alone.
    return {
        "metadata": {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "python": platform.python_version(),
            "python_executable": sys.executable,
            "platform": platform.platform(),
            "pytest": pytest_version,
            "crash_after_n": 4,
            "file_sha256": {
                path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in measured_files if path.is_file()
            },
        },
        "m1": run_delete_visibility_drill(),
        "m2": m2,
        "m3": run_crash_and_replay_proof(),
        "m4": run_slot_hygiene_drill(),
        "m5": m5,
    }


def main() -> None:
    """Demonstrate every milestone, optionally saving actual run evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--evidence-dir", type=Path,
        help="Write lab-evidence.json and m3-proof.json to this directory",
    )
    args = parser.parse_args()
    evidence = collect_lab_evidence()
    print("=== LAB 18 Smoke Run ===")
    m1 = evidence["m1"]
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    m2 = evidence["m2"]
    print(
        f"[M2 Outbox Atomic]      committed={m2['committed']} "
        f"| rollback_orders={m2['rollback_order_count']} "
        f"| rollback_outbox={m2['rollback_outbox_count']}"
    )

    m3 = evidence["m3"]
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )
    print(
        f"[M3 Controls]           golden={m3['golden_count']} rows/{m3['golden_total_cod_vnd']} VND "
        f"| append={m3['append_baseline_count']}->{m3['append_count']} rows "
        f"| replay_extra_rows={m3['replay_extra_rows']}"
    )

    m4 = evidence["m4"]
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_paused={m4['lag_while_paused_bytes']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']} "
        f"| retained_after_drop={m4['retained_wal_after_drop_bytes']}"
    )

    for name, result in evidence["m5"].items():
        if isinstance(result, dict):
            print(
                f"[M5 Schema BACKWARD]    {name}: compatible={result['compatible']} "
                f"| registered_version={result['registered_version']} "
                f"| reasons={result['reasons']}"
            )

    if args.evidence_dir is not None:
        args.evidence_dir.mkdir(parents=True, exist_ok=True)
        for filename, data in (("lab-evidence.json", evidence), ("m3-proof.json", m3)):
            destination = args.evidence_dir / filename
            destination.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            print(f"Saved evidence: {destination}")
    print("Smoke run completed. Run pytest to verify all milestones and edge cases.")


if __name__ == "__main__":
    main()
