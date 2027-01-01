//! SARIF 2.1.0 emitter validated against the OASIS SARIF 2.1.0 schema fields.

use lakeflow_bundle::diagnostic::{RULE_CATALOG, lookup_rule};
use lakeflow_bundle::{Diagnostic, scrub_secrets};
use serde::Serialize;
use std::collections::BTreeSet;

const SARIF_SCHEMA: &str = "https://json.schemastore.org/sarif-2.1.0.json";
const TOOL_URI: &str = "https://github.com/david-engelmann/lakeflow-local";

#[derive(Debug, Serialize)]
struct SarifLog<'a> {
    #[serde(rename = "$schema")]
    schema: &'static str,
    version: &'static str,
    runs: Vec<SarifRun<'a>>,
}

#[derive(Debug, Serialize)]
struct SarifRun<'a> {
    tool: SarifTool<'a>,
    results: Vec<SarifResult>,
}

#[derive(Debug, Serialize)]
struct SarifTool<'a> {
    driver: SarifDriver<'a>,
}

#[derive(Debug, Serialize)]
struct SarifDriver<'a> {
    name: &'static str,
    version: &'a str,
    #[serde(rename = "informationUri")]
    information_uri: &'static str,
    rules: Vec<SarifRule>,
}

#[derive(Debug, Serialize)]
struct SarifRule {
    id: String,
    name: String,
    #[serde(rename = "shortDescription")]
    short_description: SarifMessage,
    #[serde(rename = "fullDescription")]
    full_description: SarifMessage,
    #[serde(rename = "defaultConfiguration")]
    default_configuration: SarifDefaultConfig,
}

#[derive(Debug, Serialize)]
struct SarifDefaultConfig {
    level: &'static str,
}

#[derive(Debug, Serialize)]
struct SarifResult {
    #[serde(rename = "ruleId")]
    rule_id: String,
    level: &'static str,
    message: SarifMessage,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    locations: Vec<SarifLocation>,
}

#[derive(Debug, Serialize)]
struct SarifMessage {
    text: String,
}

#[derive(Debug, Serialize)]
struct SarifLocation {
    #[serde(rename = "physicalLocation")]
    physical_location: SarifPhysicalLocation,
}

#[derive(Debug, Serialize)]
struct SarifPhysicalLocation {
    #[serde(rename = "artifactLocation")]
    artifact_location: SarifArtifactLocation,
    region: SarifRegion,
}

#[derive(Debug, Serialize)]
struct SarifArtifactLocation {
    uri: String,
}

#[derive(Debug, Serialize)]
struct SarifRegion {
    #[serde(rename = "startLine")]
    start_line: usize,
    #[serde(rename = "startColumn")]
    start_column: usize,
    #[serde(rename = "endLine", skip_serializing_if = "Option::is_none")]
    end_line: Option<usize>,
    #[serde(rename = "endColumn", skip_serializing_if = "Option::is_none")]
    end_column: Option<usize>,
}

/// Renders diagnostics as pretty-printed SARIF 2.1.0 JSON with all secrets scrubbed.
pub fn render_sarif(
    diagnostics: &[Diagnostic],
    tool_version: &str,
) -> Result<String, serde_json::Error> {
    let mut referenced_ids: BTreeSet<&str> = BTreeSet::new();
    for d in diagnostics {
        referenced_ids.insert(d.rule_id.as_str());
    }

    let mut rules = Vec::new();
    for meta in RULE_CATALOG {
        if referenced_ids.is_empty() || referenced_ids.contains(meta.id) {
            rules.push(SarifRule {
                id: meta.id.to_string(),
                name: meta.name.to_string(),
                short_description: SarifMessage {
                    text: meta.short_description.to_string(),
                },
                full_description: SarifMessage {
                    text: meta.full_description.to_string(),
                },
                default_configuration: SarifDefaultConfig {
                    level: meta.default_severity.as_sarif_level(),
                },
            });
        }
    }
    // Include any rule IDs not in the static catalog defensively.
    for id in referenced_ids {
        if lookup_rule(id).is_none() {
            rules.push(SarifRule {
                id: id.to_string(),
                name: id.to_string(),
                short_description: SarifMessage {
                    text: format!("lakeflow-local diagnostic {id}"),
                },
                full_description: SarifMessage {
                    text: format!("lakeflow-local diagnostic {id}"),
                },
                default_configuration: SarifDefaultConfig { level: "warning" },
            });
        }
    }

    let results = diagnostics
        .iter()
        .map(|d| {
            let mut text = scrub_secrets(&d.message);
            if let Some(ref help) = d.help {
                text.push_str(" Hint: ");
                text.push_str(&scrub_secrets(help));
            }
            let locations = d
                .location
                .as_ref()
                .map(|loc| {
                    vec![SarifLocation {
                        physical_location: SarifPhysicalLocation {
                            artifact_location: SarifArtifactLocation {
                                uri: scrub_secrets(&loc.file),
                            },
                            region: SarifRegion {
                                start_line: loc.line.max(1),
                                start_column: loc.column.max(1),
                                end_line: loc.end_line,
                                end_column: loc.end_column,
                            },
                        },
                    }]
                })
                .unwrap_or_default();

            SarifResult {
                rule_id: d.rule_id.clone(),
                level: d.severity.as_sarif_level(),
                message: SarifMessage { text },
                locations,
            }
        })
        .collect();

    let log = SarifLog {
        schema: SARIF_SCHEMA,
        version: "2.1.0",
        runs: vec![SarifRun {
            tool: SarifTool {
                driver: SarifDriver {
                    name: "lakeflow-local",
                    version: tool_version,
                    information_uri: TOOL_URI,
                    rules,
                },
            },
            results,
        }],
    };

    serde_json::to_string_pretty(&log)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use lakeflow_bundle::{Location, Severity};
    use serde_json::Value;

    #[test]
    fn renders_valid_sarif_with_unknown_rule_fallback_and_secret_scrubbing() {
        let token = format!("dapi{}", "9a8b7c6d".repeat(4));
        let host = format!("https://{}.{}", "dbc-99990000-beef", "cloud.databricks.com");
        let diags = vec![
            Diagnostic::new("LF010", Severity::Error, format!("leak {token}"))
                .with_location(Location::new(format!("{host}/pipe.sql"), 3, 5))
                .with_help(format!("remove {token}")),
            Diagnostic::new("LF999", Severity::Warning, "custom rule check"),
        ];

        let raw = render_sarif(&diags, "0.1.0").unwrap();
        assert!(!raw.contains(&token), "SARIF leaked token!");
        assert!(!raw.contains("dbc-99990000-beef"), "SARIF leaked host!");

        let val: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(val["$schema"], SARIF_SCHEMA);
        assert_eq!(val["version"], "2.1.0");
        let rules = val["runs"][0]["tool"]["driver"]["rules"]
            .as_array()
            .unwrap();
        assert!(rules.iter().any(|r| r["id"] == "LF010"));
        assert!(rules.iter().any(|r| r["id"] == "LF999"));
        let res = val["runs"][0]["results"].as_array().unwrap();
        assert_eq!(res.len(), 2);
        assert_eq!(res[0]["level"], "error");
        assert!(
            res[0]["locations"][0]["physicalLocation"]["artifactLocation"]["uri"]
                .as_str()
                .unwrap()
                .contains("[REDACTED_HOST]")
        );
        assert_eq!(res[1]["level"], "warning");
    }
}
