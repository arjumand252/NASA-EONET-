"""Bronze layer: latest snapshot of EONET natural events."""

from pyspark import pipelines as dp

from eonet_client import EVENTS_LOOKBACK_DAYS, fetch_endpoint
from event_mapping import event_rows_from_payload


@dp.materialized_view(
    comment=(
        f"Latest snapshot of EONET natural events from the last {EVENTS_LOOKBACK_DAYS} days, "
        "with ingestion metadata."
    )
)
@dp.expect_or_fail("valid_event", "id IS NOT NULL AND title IS NOT NULL")
def bronze_events():
    payload = fetch_endpoint("events", {"days": EVENTS_LOOKBACK_DAYS})
    rows = event_rows_from_payload(payload)
    return spark.createDataFrame(rows)
