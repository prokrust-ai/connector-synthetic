use prokrust_connector_sdk::{conformance::scan_single_file, make_selector};
use prokrust_connector_synthetic::Synthetic;
use serde_json::json;

async fn scan(rows: u32) -> bytes::Bytes {
    let config = serde_json::from_value(json!({
        "seed": 42,
        "partitions": 1,
        "rowsPerPartition": rows,
    }))
    .unwrap();
    scan_single_file(
        Synthetic::new(config).unwrap(),
        Synthetic::schemas().unwrap(),
        make_selector("v1", &json!({"dataset": "events"})).unwrap(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn stages_a_deterministic_csv_file() {
    let expected = concat!(
        "event_id,event_time,value\n",
        "event-00000000000000000000,2026-01-01T00:00:00Z,000042\n",
        "event-00000000000000000001,2026-01-02T00:00:00Z,000043\n",
        "event-00000000000000000002,2026-01-03T00:00:00Z,000044\n",
        "event-00000000000000000003,2026-01-04T00:00:00Z,000045\n",
    );
    assert_eq!(scan(4).await, expected.as_bytes());
}

#[tokio::test]
async fn stages_the_header_for_an_empty_partition() {
    assert_eq!(scan(0).await, "event_id,event_time,value\n");
}
