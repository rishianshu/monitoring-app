use anyhow::Result;
use chrono::Utc;
use ma_core::YarnAppRecord;
use ma_integration_tests::RuntimeFixture;

#[tokio::test]
async fn job_queue_overflow_increments_drop_counter() -> Result<()> {
    let fixture = RuntimeFixture::start_yarn_fixture().await?;
    let handle = fixture.handle();
    for idx in 0..11_000 {
        handle.record_yarn(sample_job(format!("app-{idx}").as_str()));
    }
    assert!(
        handle.dropped_jobs() > 0,
        "job drop counter did not increment"
    );
    Ok(())
}

fn sample_job(app_id: &str) -> YarnAppRecord {
    YarnAppRecord {
        ts: Utc::now(),
        app_id: app_id.to_string(),
        name: format!("job-{app_id}"),
        user: "etl".into(),
        queue: "root.default".into(),
        app_type: "spark".into(),
        state: "RUNNING".into(),
        final_status: "UNDEFINED".into(),
        started_ts: Some(Utc::now()),
        finished_ts: None,
        duration_s: 120,
        wait_s: 30,
        status: "green".into(),
        reason: None,
        last_change_ts: Utc::now(),
        tags: Default::default(),
    }
}
