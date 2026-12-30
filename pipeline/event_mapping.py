"""Pure mapping from EONET API payloads to bronze-ready event rows."""

import json
import uuid
from datetime import datetime, timezone


def event_rows_from_payload(payload: dict) -> list[dict]:
    """Map API events to rows, applying the bronze layer's field defaults."""
    ingested_at = datetime.now(timezone.utc)
    return [
        {
            "id": event["id"],
            "title": event["title"],
            "description": event.get("description") or "",
            # Keep the mixed-type GeoJSON as text so Spark never has to infer
            # a struct from a list whose elements contain both strings and lists.
            "geometries": json.dumps(event.get("geometries", [])),
            "categories": event.get("categories", []),
            "sources": event.get("sources", []),
            "ingestion_id": str(uuid.uuid4()),
            "ingestion_timestamp": ingested_at,
        }
        for event in payload.get("events", [])
    ]
