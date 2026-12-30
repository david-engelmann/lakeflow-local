#![allow(clippy::unwrap_used, clippy::expect_used)]

use serde_json::Value;
use std::collections::BTreeSet;
use std::process::Command;
use tempfile::TempDir;

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_lakeflow-local")
}

#[test]
fn init_scaffold_passes_validate_graph_plan_and_test() {
    let tmp = TempDir::new().unwrap();
    let project = tmp.path().join("demo");

    let out = Command::new(bin_path())
        .args(["init", "--out", project.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // validate --target prod --format sarif --fail-on warning
    let val = Command::new(bin_path())
        .args([
            "validate",
            "--path",
            project.to_str().unwrap(),
            "--target",
            "prod",
            "--format",
            "sarif",
            "--fail-on",
            "warning",
        ])
        .output()
        .unwrap();
    assert_eq!(
        val.status.code(),
        Some(0),
        "expected exit 0, stdout: {}, stderr: {}",
        String::from_utf8_lossy(&val.stdout),
        String::from_utf8_lossy(&val.stderr)
    );
    let sarif: Value = serde_json::from_slice(&val.stdout).unwrap();
    assert_eq!(sarif["version"], "2.1.0");
    assert_eq!(
        sarif["$schema"],
        "https://json.schemastore.org/sarif-2.1.0.json"
    );
    assert_eq!(sarif["runs"][0]["tool"]["driver"]["name"], "lakeflow-local");
    assert_eq!(sarif["runs"][0]["results"].as_array().unwrap().len(), 0);

    // graph mermaid / dot / json
    for fmt in ["mermaid", "dot", "json"] {
        let g = Command::new(bin_path())
            .args([
                "graph",
                "--path",
                project.to_str().unwrap(),
                "--format",
                fmt,
            ])
            .output()
            .unwrap();
        assert_eq!(g.status.code(), Some(0), "graph {fmt} failed");
        let text = String::from_utf8_lossy(&g.stdout);
        assert!(
            text.contains("silver_orders"),
            "graph {fmt} missing silver_orders: {text}"
        );
    }

    // plan --target prod --format json
    let p = Command::new(bin_path())
        .args([
            "plan",
            "--path",
            project.to_str().unwrap(),
            "--target",
            "prod",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert_eq!(p.status.code(), Some(0));
    let plan: Value = serde_json::from_slice(&p.stdout).unwrap();
    assert_eq!(plan["bundle_name"], "lakeflow_medallion_demo");
    assert_eq!(plan["target"]["name"], "prod");
    assert_eq!(plan["pipelines"][0]["target_schema"], "orders_prod");
    assert_eq!(plan["pipelines"][0]["development"], false);

    // test --format json (real DataFusion dry-run!)
    let t = Command::new(bin_path())
        .args([
            "test",
            "--path",
            project.to_str().unwrap(),
            "--fixtures",
            "fixtures",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        t.status.code(),
        Some(0),
        "test failed: stdout={}, stderr={}",
        String::from_utf8_lossy(&t.stdout),
        String::from_utf8_lossy(&t.stderr)
    );
    let dry_run: Value = serde_json::from_slice(&t.stdout).unwrap();
    let datasets = dry_run["datasets"].as_array().unwrap();
    assert!(
        datasets
            .iter()
            .any(|d| d["dataset"] == "gold_daily_revenue")
    );
}

#[test]
fn catches_realistic_broken_medallion_bundle_and_scrubs_secrets() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::create_dir_all(root.join("fixtures")).unwrap();

    // Build synthetic secret at runtime so no secret-shaped literal is committed.
    let fake_token = format!("dapi{}", "1234abcd".repeat(4));

    std::fs::write(
        root.join("databricks.yml"),
        format!(
            r#"
bundle:
  name: broken_medallion
variables:
  catalog:
    default: main
targets:
  dev:
    mode: development
    default: true
resources:
  pipelines:
    broken_pipe:
      name: "${{var.missing_env}} broken"
      catalog: ${{var.catalog}}
      schema: dev_schema
      configuration:
        auth_token: "{fake_token}"
      libraries:
        - file:
            path: src/broken.sql
  jobs:
    nightly:
      schedule:
        quartz_cron_expression: "0 0 * * *"
      tasks:
        - task_key: run_pipe
          pipeline_task:
            pipeline_id: broken_pipe
"#
        ),
    )
    .unwrap();

    std::fs::write(
        root.join("src/broken.sql"),
        r#"
CREATE OR REFRESH MATERIALIZED VIEW cycle_a AS
SELECT * FROM LIVE.cycle_b;

CREATE OR REFRESH MATERIALIZED VIEW cycle_b AS
SELECT * FROM LIVE.cycle_a;

CREATE OR REFRESH MATERIALIZED VIEW bad_pipe AS
FROM LIVE.missing_bronze
|> RENAME a AS b;

CREATE OR REFRESH MATERIALIZED VIEW gold_orders (
  CONSTRAINT min_amt EXPECT (amount > 100) ON VIOLATION FAIL UPDATE,
  CONSTRAINT max_amt EXPECT (amount < 10) ON VIOLATION DROP ROW
)
TBLPROPERTIES ('layer' = 'gold')
AS
SELECT order_id, amount FROM raw_orders;

APPLY CHANGES INTO LIVE.unregistered_dim
FROM STREAM(LIVE.missing_src)
STORED AS SCD TYPE 3;
"#,
    )
    .unwrap();

    std::fs::write(
        root.join("fixtures/raw_orders.csv"),
        "order_id,amount\n1,5.0\n2,200.0\n",
    )
    .unwrap();

    // Validate returns exit code 3 and valid SARIF 2.1.0 with zero secret leakage.
    let val = Command::new(bin_path())
        .args([
            "validate",
            "--path",
            root.to_str().unwrap(),
            "--format",
            "sarif",
            "--fail-on",
            "error",
        ])
        .output()
        .unwrap();
    assert_eq!(val.status.code(), Some(3));
    let stdout = String::from_utf8_lossy(&val.stdout);
    assert!(!stdout.contains(&fake_token), "SARIF leaked secret!");

    let sarif: Value = serde_json::from_str(&stdout).unwrap();
    let rule_ids: BTreeSet<&str> = sarif["runs"][0]["results"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["ruleId"].as_str())
        .collect();

    for expected in [
        "LF005", "LF009", "LF010", "LF101", "LF102", "LF202", "LF300", "LF301", "LF302", "LF303",
        "LF401",
    ] {
        assert!(
            rule_ids.contains(expected),
            "missing {expected} in {rule_ids:?}"
        );
    }

    // Dry-run test catches expect_or_fail violation (LF210) with exit code 3.
    let test_out = Command::new(bin_path())
        .args([
            "test",
            "--path",
            root.to_str().unwrap(),
            "--fixtures",
            "fixtures",
            "--format",
            "text",
        ])
        .output()
        .unwrap();
    assert_eq!(test_out.status.code(), Some(3));
    let test_text = String::from_utf8_lossy(&test_out.stdout);
    assert!(
        test_text.contains("LF210"),
        "expected LF210 in: {test_text}"
    );

    // Markdown and JSON outputs must also scrub the secret.
    for fmt in ["text", "json", "markdown"] {
        let out = Command::new(bin_path())
            .args([
                "validate",
                "--path",
                root.to_str().unwrap(),
                "--format",
                fmt,
            ])
            .output()
            .unwrap();
        let txt = String::from_utf8_lossy(&out.stdout);
        assert!(!txt.contains(&fake_token), "{fmt} leaked secret!");
    }
}
