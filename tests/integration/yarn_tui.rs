use anyhow::Result;
use chrono::Utc;
use ma_core::YarnAppRecord;
use ma_integration_tests::{wait_for_yarn_event, RuntimeFixture};
use ma_tui::job_panel_rows;
use tokio::time::Duration;

#[tokio::test]
async fn tui_jobs_panel_receives_events() -> Result<()> {
    let fixture = RuntimeFixture::start_yarn_fixture().await?;
    let handle = fixture.handle();
    let record = wait_for_yarn_event(&handle, "application_1", Duration::from_secs(5)).await?;
    assert_eq!(record.queue, "root.default");
    Ok(())
}

#[test]
fn jobs_panel_sorts_and_filters() {
    let now = Utc::now();
    let records = vec![
        sample_job(
            "app-green",
            "root.default",
            "spark",
            "RUNNING",
            "green",
            90,
            now,
        ),
        sample_job(
            "app-yellow",
            "root.analytics",
            "flink",
            "RUNNING",
            "yellow",
            600,
            now,
        ),
        sample_job(
            "app-red",
            "root.default",
            "spark",
            "FAILED",
            "red",
            120,
            now,
        ),
        sample_job(
            "app-unknown",
            "root.dev",
            "spark",
            "UNKNOWN",
            "unknown",
            30,
            now,
        ),
    ];
    let ordered = job_panel_rows(&records, None, None);
    let ids: Vec<_> = ordered.iter().map(|rec| rec.app_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["app-red", "app-yellow", "app-unknown", "app-green"]
    );

    let queue_filtered = job_panel_rows(&records, Some("root.analytics"), None);
    assert_eq!(queue_filtered.len(), 1);
    assert_eq!(queue_filtered[0].app_id, "app-yellow");

    let type_filtered = job_panel_rows(&records, None, Some("spark"));
    assert!(type_filtered.iter().all(|rec| rec.app_type == "spark"));
    let type_ids: Vec<_> = type_filtered
        .iter()
        .map(|rec| rec.app_id.as_str())
        .collect();
    assert_eq!(type_ids, vec!["app-red", "app-unknown", "app-green"]);
}

fn sample_job(
    app_id: &str,
    queue: &str,
    app_type: &str,
    state: &str,
    status: &str,
    wait_s: i64,
    ts: chrono::DateTime<Utc>,
) -> YarnAppRecord {
    YarnAppRecord {
        ts,
        app_id: app_id.into(),
        name: format!("name-{app_id}"),
        user: "etl".into(),
        queue: queue.into(),
        app_type: app_type.into(),
        state: state.into(),
        final_status: state.into(),
        started_ts: Some(ts),
        finished_ts: None,
        duration_s: 120,
        wait_s,
        status: status.into(),
        reason: None,
        last_change_ts: ts,
        tags: Default::default(),
    }
}
