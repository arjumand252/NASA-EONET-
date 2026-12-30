"""Tests for pure bronze event mapping, including source-data defaults."""

import json

import pytest

from event_mapping import event_rows_from_payload


def event_payload(**overrides):
    event = {
        "id": "EONET_1",
        "title": "Wildfire",
        "description": "A controlled test event",
        "geometries": [{"date": "2026-01-01", "type": "Point", "coordinates": [10.0, 20.0]}],
        "categories": [{"id": "8", "title": "Wildfires"}],
        "sources": [{"id": "1", "title": "Cal FIRES"}],
    }
    event.update(overrides)
    return {"events": [event]}


def test_maps_a_complete_event_to_bronze_fields():
    rows = event_rows_from_payload(event_payload())

    assert len(rows) == 1
    row = rows[0]
    assert row["id"] == "EONET_1"
    assert row["title"] == "Wildfire"
    assert row["description"] == "A controlled test event"
    assert json.loads(row["geometries"]) == event_payload()["events"][0]["geometries"]
    assert row["categories"] == [{"id": "8", "title": "Wildfires"}]
    assert row["sources"] == [{"id": "1", "title": "Cal FIRES"}]
    assert row["ingestion_timestamp"].tzinfo is not None


def test_missing_optional_fields_receive_empty_defaults():
    event = event_payload()["events"][0]
    for field in ["description", "geometries", "categories", "sources"]:
        del event[field]
    payload = {"events": [event]}

    rows = event_rows_from_payload(payload)

    assert rows[0]["description"] == ""
    assert json.loads(rows[0]["geometries"]) == []
    assert rows[0]["categories"] == []
    assert rows[0]["sources"] == []


def test_explicit_null_collections_are_preserved():
    payload = event_payload(description=None, geometries=None, categories=None, sources=None)

    row = event_rows_from_payload(payload)[0]

    assert row["description"] == ""
    assert json.loads(row["geometries"]) is None
    assert row["categories"] is None
    assert row["sources"] is None


def test_provenance_ids_are_distinct():
    payload = event_payload()
    payload["events"].append(dict(payload["events"][0], id="EONET_2"))

    rows = event_rows_from_payload(payload)

    assert len({row["ingestion_id"] for row in rows}) == len(rows)


@pytest.mark.parametrize("field", ["id", "title"])
def test_required_api_fields_are_not_silently_discarded(field):
    payload = event_payload()
    del payload["events"][0][field]

    with pytest.raises(KeyError):
        event_rows_from_payload(payload)


def test_empty_event_list_returns_an_empty_batch():
    assert event_rows_from_payload({"events": []}) == []
    assert event_rows_from_payload({}) == []
