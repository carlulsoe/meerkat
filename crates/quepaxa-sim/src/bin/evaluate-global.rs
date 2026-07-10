#[cfg(not(kani))]
use quepaxa_sim::global_evaluation_report;

#[cfg(not(kani))]
fn main() -> Result<(), String> {
    let report =
        global_evaluation_report().map_err(|error| format!("evaluation failed: {error:?}"))?;
    println!(
        "{}",
        serde_json::to_string_pretty(&report)
            .map_err(|error| format!("encode evaluation report: {error}"))?
    );
    Ok(())
}

#[cfg(kani)]
fn main() {}
