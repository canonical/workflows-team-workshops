#!/usr/bin/env python3
"""Create/update the NiFi document-splitting ingestion flow via the REST API."""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

BASE_URL = f"http://127.0.0.1:{os.getenv('NIFI_LOCAL_PORT', '18080')}/nifi-api"
CLIENT_ID = "nifi-self-host-llm-bootstrap"
SPLIT_LINE_COUNT = os.getenv("NIFI_SPLIT_LINE_COUNT", "24")
SPLIT_MAX_SIZE = os.getenv("NIFI_SPLIT_MAX_SIZE", "16 KB")
ROOT_GROUP_ID = "root"

PROCESSOR_NAMES = {
    "get": "Workshop - Read Markdown Documents",
    "split": "Workshop - Split Documents into Chunks",
    "update": "Workshop - Add Chunk Metadata",
    "invoke": "Workshop - Send Chunk to RAG API",
    "log": "Workshop - Log Ingestion Errors",
}

PROCESSOR_TYPES = {
    "get": "org.apache.nifi.processors.standard.GetFile",
    "split": "org.apache.nifi.processors.standard.SplitText",
    "update": "org.apache.nifi.processors.attributes.UpdateAttribute",
    "invoke": "org.apache.nifi.processors.standard.InvokeHTTP",
    "log": "org.apache.nifi.processors.standard.LogAttribute",
}


def request(
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            raw = response.read()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:2000]
        raise RuntimeError(
            f"NiFi API {method} {path} returned HTTP {exc.code}: {detail}"
        ) from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Cannot reach NiFi REST API at {BASE_URL}: {exc}") from exc


def processor_types() -> dict[str, dict[str, Any]]:
    data = request("GET", "/flow/processor-types")
    return {
        entry.get("type", ""): entry
        for entry in data.get("processorTypes", [])
        if entry.get("type")
    }


def bundle_for(type_info: dict[str, Any]) -> dict[str, str] | None:
    nested = type_info.get("bundle")
    if isinstance(nested, dict) and all(
        key in nested for key in ("group", "artifact", "version")
    ):
        return {key: str(nested[key]) for key in ("group", "artifact", "version")}
    if all(key in type_info for key in ("group", "artifact", "version")):
        return {
            key: str(type_info[key])
            for key in ("group", "artifact", "version")
        }
    return None


def existing_processors() -> dict[str, dict[str, Any]]:
    data = request("GET", f"/process-groups/{ROOT_GROUP_ID}/processors")
    return {
        processor.get("component", {}).get("name", ""): processor
        for processor in data.get("processors", [])
    }


def existing_connections() -> list[dict[str, Any]]:
    data = request("GET", f"/process-groups/{ROOT_GROUP_ID}/connections")
    return data.get("connections", [])


def processor_entity(processor_id: str) -> dict[str, Any]:
    return request("GET", f"/processors/{processor_id}")


def processor_state(processor_id: str) -> tuple[dict[str, Any], str]:
    entity = processor_entity(processor_id)
    component = entity.get("component", {})
    state = (
        component.get("physicalState")
        or component.get("state")
        or entity.get("status", {}).get("runStatus")
        or "UNKNOWN"
    )
    return entity, str(state).upper()


def scheduled_processor_state(entity: dict[str, Any]) -> str:
    component = entity.get("component", {})
    state = (
        component.get("state")
        or entity.get("status", {}).get("runStatus")
        or component.get("physicalState")
        or "UNKNOWN"
    )
    return str(state).upper()


def active_thread_count(processor_id: str) -> int:
    data = request("GET", f"/flow/processors/{processor_id}/status")
    processor_status = data.get("processorStatus", {})
    snapshot = processor_status.get("aggregateSnapshot", {})
    if "activeThreadCount" not in snapshot:
        raise RuntimeError(
            f"NiFi did not return activeThreadCount for processor {processor_id}"
        )
    return int(snapshot["activeThreadCount"] or 0)


def set_processor_state(processor_id: str, target_state: str) -> None:
    target_state = target_state.upper()
    entity, current_state = processor_state(processor_id)
    scheduled_state = scheduled_processor_state(entity)

    if target_state == "STOPPED":
        # A processor can report scheduled state STOPPED while its physical
        # state is still STARTING. Explicitly request STOPPED in that case.
        should_request_state = (
            current_state != "STOPPED" or active_thread_count(processor_id) > 0
        )
    else:
        # Do not resubmit RUNNING while NiFi is already transitioning from
        # STARTING to RUNNING.
        should_request_state = scheduled_state != target_state

    if should_request_state:
        revision = entity.get("revision", {})
        request(
            "PUT",
            f"/processors/{processor_id}/run-status",
            {
                "revision": {
                    "version": revision.get("version", 0),
                    "clientId": CLIENT_ID,
                },
                "state": target_state,
                "disconnectedNodeAcknowledged": False,
            },
        )

    last_active = 0
    for _ in range(60):
        _, current_state = processor_state(processor_id)
        if current_state == target_state:
            if target_state != "STOPPED":
                return
            last_active = active_thread_count(processor_id)
            if last_active == 0:
                return
        time.sleep(1)

    if target_state == "STOPPED":
        detail = f"state={current_state}, activeThreadCount={last_active}"
    else:
        detail = f"state={current_state}"
    raise RuntimeError(
        f"Processor {processor_id} did not reach {target_state} ({detail})"
    )


def delete_connection(connection: dict[str, Any]) -> None:
    connection_id = connection.get("id")
    if not connection_id:
        raise RuntimeError(f"Cannot delete connection without an ID: {connection}")
    revision = connection.get("revision", {})
    query = urllib.parse.urlencode(
        {
            "version": revision.get("version", 0),
            "clientId": CLIENT_ID,
        }
    )
    request("DELETE", f"/connections/{connection_id}?{query}")


def remove_connections_touching(processor_ids: set[str]) -> None:
    """Remove old/stale connections touching any processor managed by this flow."""
    if not processor_ids:
        return

    to_delete: list[dict[str, Any]] = []
    for connection in existing_connections():
        component = connection.get("component", {})
        source_id = component.get("source", {}).get("id")
        destination_id = component.get("destination", {}).get("id")
        if source_id in processor_ids or destination_id in processor_ids:
            to_delete.append(connection)

    for connection in to_delete:
        delete_connection(connection)

    deleted_ids = {connection.get("id") for connection in to_delete}
    for _ in range(30):
        remaining_ids = {
            connection.get("id")
            for connection in existing_connections()
            if connection.get("id") in deleted_ids
        }
        if not remaining_ids:
            return
        time.sleep(1)

    raise RuntimeError(
        "NiFi did not remove stale connections touching workshop processors: "
        + ", ".join(sorted(str(item) for item in remaining_ids))
    )



def remove_unexpected_connections(
    processor_ids: set[str],
    expected_edges: set[tuple[str, str, str]],
) -> None:
    """Remove stale edges but preserve the intended queues and their FlowFiles."""
    to_delete: list[dict[str, Any]] = []
    for connection in existing_connections():
        component = connection.get("component", {})
        source_id = component.get("source", {}).get("id")
        destination_id = component.get("destination", {}).get("id")
        if source_id not in processor_ids and destination_id not in processor_ids:
            continue

        selected = {
            str(relationship)
            for relationship in component.get("selectedRelationships", [])
        }
        is_expected = bool(selected) and all(
            (source_id, destination_id, relationship) in expected_edges
            for relationship in selected
        )
        if not is_expected:
            to_delete.append(connection)

    for connection in to_delete:
        delete_connection(connection)

    deleted_ids = {connection.get("id") for connection in to_delete}
    for _ in range(30):
        remaining_ids = {
            connection.get("id")
            for connection in existing_connections()
            if connection.get("id") in deleted_ids
        }
        if not remaining_ids:
            return
        time.sleep(1)

    raise RuntimeError(
        "NiFi did not remove stale connections touching workshop processors: "
        + ", ".join(sorted(str(item) for item in remaining_ids))
    )

def remove_processor(name: str) -> None:
    """Remove the legacy unsplit InvokeHTTP processor when upgrading an old flow."""
    entity = existing_processors().get(name)
    if not entity:
        return

    processor_id = entity["id"]
    set_processor_state(processor_id, "STOPPED")
    remove_connections_touching({processor_id})

    entity = processor_entity(processor_id)
    revision = entity.get("revision", {})
    query = urllib.parse.urlencode(
        {
            "version": revision.get("version", 0),
            "clientId": CLIENT_ID,
        }
    )
    request("DELETE", f"/processors/{processor_id}?{query}")
    print(f"[workshop] Removed the previous unsplit processor: {name}")


def ensure_processor(
    name: str,
    processor_type: str,
    properties: dict[str, str],
    type_info: dict[str, Any],
    *,
    x: float,
    y: float,
    scheduling_period: str = "10 sec",
    concurrent_tasks: int = 1,
) -> str:
    """Create a processor or update its properties while leaving all relationships unassigned."""
    current = existing_processors().get(name)
    if current:
        processor_id = current["id"]
        set_processor_state(processor_id, "STOPPED")
        current = processor_entity(processor_id)
        component = current["component"]
        config = component.setdefault("config", {})
        merged = dict(config.get("properties") or {})
        merged.update(properties)
        config["properties"] = merged
        config["schedulingStrategy"] = "TIMER_DRIVEN"
        config["schedulingPeriod"] = scheduling_period
        config["executionNode"] = "ALL"
        config["concurrentlySchedulableTaskCount"] = concurrent_tasks
        # Relationships are configured after the real processor relationships
        # and connections have been discovered/reconciled.
        config["autoTerminatedRelationships"] = []
        component["position"] = {"x": x, "y": y}
        component["type"] = processor_type
        request(
            "PUT",
            f"/processors/{processor_id}",
            {
                "revision": {
                    "version": current.get("revision", {}).get("version", 0),
                    "clientId": CLIENT_ID,
                },
                "component": component,
            },
        )
        return processor_id

    component: dict[str, Any] = {
        "name": name,
        "type": processor_type,
        "position": {"x": x, "y": y},
        "config": {
            "properties": properties,
            "schedulingStrategy": "TIMER_DRIVEN",
            "schedulingPeriod": scheduling_period,
            "executionNode": "ALL",
            "concurrentlySchedulableTaskCount": concurrent_tasks,
            "autoTerminatedRelationships": [],
        },
    }
    bundle = bundle_for(type_info)
    if bundle:
        component["bundle"] = bundle

    created = request(
        "POST",
        f"/process-groups/{ROOT_GROUP_ID}/processors",
        {
            "revision": {"version": 0, "clientId": CLIENT_ID},
            "component": component,
        },
    )
    processor_id = created.get("id") or created.get("component", {}).get("id")
    if not processor_id:
        raise RuntimeError(
            f"NiFi did not return an ID when creating processor {name}: {created}"
        )
    return processor_id


def ensure_connection(
    source_id: str,
    destination_id: str,
    relationship: str,
) -> None:
    for entity in existing_connections():
        component = entity.get("component", {})
        if (
            component.get("source", {}).get("id") == source_id
            and component.get("destination", {}).get("id") == destination_id
            and relationship in component.get("selectedRelationships", [])
        ):
            return

    request(
        "POST",
        f"/process-groups/{ROOT_GROUP_ID}/connections",
        {
            "revision": {"version": 0, "clientId": CLIENT_ID},
            "component": {
                "source": {
                    "id": source_id,
                    "groupId": ROOT_GROUP_ID,
                    "type": "PROCESSOR",
                },
                "destination": {
                    "id": destination_id,
                    "groupId": ROOT_GROUP_ID,
                    "type": "PROCESSOR",
                },
                "parentGroupId": ROOT_GROUP_ID,
                "selectedRelationships": [relationship],
                "flowFileExpiration": "0 sec",
                "backPressureObjectThreshold": 1000,
                "backPressureDataSizeThreshold": "100 MB",
                "prioritizers": [],
            },
        },
    )


def property_key(type_info: dict[str, Any], *candidates: str) -> str:
    keys = set((type_info.get("propertyDescriptors") or {}).keys())
    for candidate in candidates:
        if candidate in keys:
            return candidate
    return candidates[0]


def relationship_names(processor_id: str) -> set[str]:
    """Read relationships from a configured processor instance, not processor-type metadata."""
    entity = processor_entity(processor_id)
    component = entity.get("component", {})
    relationships = component.get("relationships", [])
    names = {
        str(item["name"])
        for item in relationships
        if item.get("name")
    }
    if not names:
        name = component.get("name", processor_id)
        raise RuntimeError(
            f"NiFi returned no relationships for processor {name} ({processor_id})"
        )
    return names


def matching_relationships(
    available: set[str],
    candidates: tuple[str, ...],
) -> set[str]:
    by_lower = {name.casefold(): name for name in available}
    return {
        by_lower[candidate.casefold()]
        for candidate in candidates
        if candidate.casefold() in by_lower
    }


def find_relationship(
    available: set[str],
    *candidates: str,
    processor_name: str,
) -> str:
    matches = matching_relationships(available, tuple(candidates))
    if not matches:
        raise RuntimeError(
            f"Processor {processor_name} does not expose any of the expected "
            f"relationships {candidates}. Available relationships: {sorted(available)}"
        )
    # A single required path relationship is expected at each main-flow stage.
    return sorted(matches)[0]


def connected_relationships() -> dict[str, set[str]]:
    connected: dict[str, set[str]] = {}
    for connection in existing_connections():
        component = connection.get("component", {})
        source_id = component.get("source", {}).get("id")
        relationships = component.get("selectedRelationships", [])
        if source_id and relationships:
            connected.setdefault(source_id, set()).update(
                str(relationship) for relationship in relationships
            )
    return connected


def set_auto_terminated_relationships(
    processor_id: str,
    relationships: set[str],
) -> None:
    """Auto-terminate only relationships that are not connected to another component."""
    entity = processor_entity(processor_id)
    component = entity.get("component", {})
    config = component.setdefault("config", {})
    desired = sorted(relationships)
    current = sorted(config.get("autoTerminatedRelationships") or [])
    if current == desired:
        return

    config["autoTerminatedRelationships"] = desired
    request(
        "PUT",
        f"/processors/{processor_id}",
        {
            "revision": {
                "version": entity.get("revision", {}).get("version", 0),
                "clientId": CLIENT_ID,
            },
            "component": component,
        },
    )


def configure_relationships(
    processor_ids: dict[str, str],
    relationships: dict[str, set[str]],
) -> None:
    connected = connected_relationships()
    for key, processor_id in processor_ids.items():
        available = relationships[key]
        connected_for_processor = connected.get(processor_id, set())
        unknown = connected_for_processor - available
        if unknown:
            raise RuntimeError(
                f"Processor {PROCESSOR_NAMES[key]} has connections using unknown "
                f"relationships: {sorted(unknown)}"
            )
        unconnected = available - connected_for_processor
        set_auto_terminated_relationships(processor_id, unconnected)
        print(
            f"[workshop] {PROCESSOR_NAMES[key]}: connected="
            f"{sorted(connected_for_processor)}, auto-terminated={sorted(unconnected)}"
        )


def validate_processors(processor_ids: dict[str, str]) -> None:
    """Fail with the actual NiFi validation message before attempting to start processors."""
    for key, processor_id in processor_ids.items():
        entity = processor_entity(processor_id)
        component = entity.get("component", {})
        errors = component.get("validationErrors") or []
        validation_status = str(component.get("validationStatus") or "").upper()
        if errors or validation_status == "INVALID":
            details = "; ".join(str(error) for error in errors)
            if not details:
                details = f"validationStatus={validation_status}"
            raise RuntimeError(
                f"Processor {PROCESSOR_NAMES[key]} ({processor_id}) is invalid: {details}"
            )


def main() -> int:
    print(f"[workshop] Configuring NiFi flow through {BASE_URL}")
    about = request("GET", "/flow/about")
    print(
        f"[workshop] Connected to NiFi "
        f"{about.get('about', {}).get('version', 'API')}"
    )

    types = processor_types()
    for key, processor_type in PROCESSOR_TYPES.items():
        if processor_type not in types:
            raise RuntimeError(
                f"Required NiFi processor is unavailable ({key}): {processor_type}"
            )

    # Remove the previous one-step flow so it cannot bypass SplitText.
    remove_processor("Workshop - Send Document to RAG API")

    type_info = {key: types[value] for key, value in PROCESSOR_TYPES.items()}

    # Create/update all processors first. Relationship auto-termination is left
    # empty until the real instance relationships and connections are known.
    processor_ids = {
        "get": ensure_processor(
            PROCESSOR_NAMES["get"],
            PROCESSOR_TYPES["get"],
            {
                "Input Directory": "/tmp/workshop-input",
                "File Filter": r"(?i).*\.md",
                "Keep Source File": "false",
                "Recurse Subdirectories": "true",
                "Polling Interval": "10 sec",
            },
            type_info["get"],
            x=250.0,
            y=380.0,
            scheduling_period="10 sec",
        ),
        "split": ensure_processor(
            PROCESSOR_NAMES["split"],
            PROCESSOR_TYPES["split"],
            {
                "Line Split Count": SPLIT_LINE_COUNT,
                "Maximum Fragment Size": SPLIT_MAX_SIZE,
                "Header Line Count": "0",
                "Remove Trailing Newlines": "false",
            },
            type_info["split"],
            x=520.0,
            y=380.0,
            scheduling_period="0 sec",
        ),
        "update": ensure_processor(
            PROCESSOR_NAMES["update"],
            PROCESSOR_TYPES["update"],
            {
                "X-Document-Id": "${segment.original.filename}",
                "X-Chunk-Index": "${fragment.index}",
                "X-Chunk-Count": "${fragment.count}",
            },
            type_info["update"],
            x=790.0,
            y=380.0,
            scheduling_period="0 sec",
        ),
        "invoke": ensure_processor(
            PROCESSOR_NAMES["invoke"],
            PROCESSOR_TYPES["invoke"],
            {
                "HTTP Method": "POST",
                property_key(type_info["invoke"], "HTTP URL", "Remote URL"):
                    "http://rag-api:8000/ingest/chunk",
                property_key(
                    type_info["invoke"],
                    "Request Body Enabled",
                    "Send Message Body",
                ): "true",
                property_key(
                    type_info["invoke"],
                    "Request Content-Type",
                    "Content-Type",
                ): "text/markdown; charset=utf-8",
                property_key(
                    type_info["invoke"],
                    "Request Header Attributes Pattern",
                    "Attributes to Send",
                ): r"^X-(Document-Id|Chunk-Index|Chunk-Count)$",
                "Response Body Ignored": "true",
            },
            type_info["invoke"],
            x=1080.0,
            y=380.0,
            scheduling_period="0 sec",
            concurrent_tasks=1,
        ),
        "log": ensure_processor(
            PROCESSOR_NAMES["log"],
            PROCESSOR_TYPES["log"],
            {
                "Log Level": "warn",
                "Log Payload": "false",
                "Attributes to Log": (
                    "filename,segment.original.filename,fragment.index,"
                    "fragment.count,invokehttp.status.code,invokehttp.status.message"
                ),
                "Log Prefix": "nifi-self-host-llm ingestion warning",
            },
            type_info["log"],
            x=1080.0,
            y=650.0,
            scheduling_period="0 sec",
        ),
    }

    # Discover relationships from the created/configured processor instances.
    relationships = {
        key: relationship_names(processor_id)
        for key, processor_id in processor_ids.items()
    }
    for key, names in relationships.items():
        print(f"[workshop] {PROCESSOR_NAMES[key]} relationships: {sorted(names)}")

    # Require the three data-path relationships. Error relationships are also
    # connected to LogAttribute when the processor exposes them.
    get_success = find_relationship(
        relationships["get"], "success", processor_name=PROCESSOR_NAMES["get"]
    )
    split_splits = find_relationship(
        relationships["split"], "splits", processor_name=PROCESSOR_NAMES["split"]
    )
    update_success = find_relationship(
        relationships["update"], "success", processor_name=PROCESSOR_NAMES["update"]
    )

    # Describe the desired topology before touching existing connections.
    # Correct existing queues are preserved; stale edges (including any
    # accidental outgoing LogAttribute success connection) are removed.
    desired_edges: set[tuple[str, str, str]] = {
        (processor_ids["get"], processor_ids["split"], get_success),
        (processor_ids["split"], processor_ids["update"], split_splits),
        (processor_ids["update"], processor_ids["invoke"], update_success),
    }

    # Route failures into LogAttribute. Connect every matching InvokeHTTP error
    # relationship rather than choosing just one of Retry/No Retry/Failure.
    error_routes = (
        ("split", ("failure",)),
        ("invoke", ("Retry", "No Retry", "Failure")),
    )
    for source_key, candidates in error_routes:
        matched = matching_relationships(relationships[source_key], candidates)
        if not matched:
            raise RuntimeError(
                f"Processor {PROCESSOR_NAMES[source_key]} exposes none of the "
                f"expected error relationships {candidates}; available: "
                f"{sorted(relationships[source_key])}"
            )
        for relationship in matched:
            desired_edges.add(
                (processor_ids[source_key], processor_ids["log"], relationship)
            )

    if not any(destination_id == processor_ids["log"]
               for _, destination_id, _ in desired_edges):
        raise RuntimeError("No error-handling connections were configured for LogAttribute")

    remove_unexpected_connections(set(processor_ids.values()), desired_edges)
    for source_id, destination_id, relationship in sorted(desired_edges):
        ensure_connection(source_id, destination_id, relationship)

    # Configure each processor to auto-terminate only relationships that are
    # not connected. This prevents both unhandled relationships and the NiFi
    # error caused by auto-terminating a relationship that already has a queue.
    configure_relationships(processor_ids, relationships)

    # Check validation before scheduling anything. This reports the actual
    # missing connection/property instead of timing out in STARTING.
    validate_processors(processor_ids)

    # Start downstream first, then work backwards to the file source.
    for key in ("log", "invoke", "update", "split", "get"):
        set_processor_state(processor_ids[key], "RUNNING")

    print("[workshop] NiFi flow is running:")
    print("  GetFile -> SplitText -> UpdateAttribute -> InvokeHTTP -> FastAPI")
    print(
        "[workshop] NiFi creates fragment.index/count; FastAPI embeds each "
        "chunk and stores it in Qdrant."
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"[workshop] ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
