use anyhow::Result;
use std::fs;

#[test]
fn adr_and_state_entries_exist() -> Result<()> {
    let adr = fs::read_to_string(
        "intents/native-singlestore-connector-v0-1/ADR-0004-native-singlestore-driver.md",
    )?;
    assert!(adr.to_lowercase().contains("singlestore"));
    let state = fs::read_to_string("sync/STATE.md")?;
    assert!(state.contains("native-singlestore-connector-v0-1"));
    Ok(())
}
