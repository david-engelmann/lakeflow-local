//! Shared diagnostic, severity, source location, and rule registry types (`LF001`–`LF499`).

use serde::{Deserialize, Serialize};
use std::fmt;

/// Diagnostic severity level mapped to SARIF 2.1.0 levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Note,
    Warning,
    Error,
}

impl Severity {
    /// Returns the SARIF 2.1.0 level string (`note`, `warning`, `error`).
    pub const fn as_sarif_level(self) -> &'static str {
        match self {
            Self::Note => "note",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }

    /// Returns the uppercase display label.
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Note => "NOTE",
            Self::Warning => "WARNING",
            Self::Error => "ERROR",
        }
    }
}

impl fmt::Display for Severity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_sarif_level())
    }
}

/// Fail-on threshold for CI policy exit code (`3`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FailOn {
    Warning,
    Error,
}

impl FailOn {
    /// Returns `true` if a diagnostic of `severity` should fail the command.
    pub const fn matches(self, severity: Severity) -> bool {
        match self {
            Self::Warning => matches!(severity, Severity::Warning | Severity::Error),
            Self::Error => matches!(severity, Severity::Error),
        }
    }
}

/// 1-based source location inside a file (normalized to forward slashes).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Location {
    pub file: String,
    pub line: usize,
    pub column: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_line: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_column: Option<usize>,
}

impl Location {
    /// Creates a point location with 1-based line and column values.
    pub fn new(file: impl Into<String>, line: usize, column: usize) -> Self {
        Self {
            file: normalize_path(&file.into()),
            line: line.max(1),
            column: column.max(1),
            end_line: None,
            end_column: None,
        }
    }

    /// Creates a span location with 1-based start and end coordinates.
    pub fn with_end(mut self, end_line: usize, end_column: usize) -> Self {
        self.end_line = Some(end_line.max(self.line));
        self.end_column = Some(end_column.max(1));
        self
    }
}

/// Normalizes Windows path separators to forward slashes and strips leading `./`.
pub fn normalize_path(path: &str) -> String {
    let normalized = path.replace('\\', "/");
    normalized
        .strip_prefix("./")
        .unwrap_or(&normalized)
        .to_string()
}

/// A single validation or dry-run finding emitted by `lakeflow-local`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub rule_id: String,
    pub severity: Severity,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<Location>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub help: Option<String>,
}

impl Diagnostic {
    /// Constructs a diagnostic, scrubbing secret-shaped values from `message` and `help`.
    pub fn new(rule_id: impl Into<String>, severity: Severity, message: impl Into<String>) -> Self {
        let msg = crate::secret::scrub_secrets(&message.into());
        Self {
            rule_id: rule_id.into(),
            severity,
            message: msg,
            location: None,
            help: None,
        }
    }

    /// Attaches a source location (also scrubbed of secret-shaped strings).
    pub fn with_location(mut self, mut loc: Location) -> Self {
        loc.file = crate::secret::scrub_secrets(&loc.file);
        self.location = Some(loc);
        self
    }

    /// Attaches an actionable remediation hint (also scrubbed).
    pub fn with_help(mut self, help: impl Into<String>) -> Self {
        self.help = Some(crate::secret::scrub_secrets(&help.into()));
        self
    }
}

/// Metadata describing a stable `lakeflow-local` rule ID for SARIF and docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleMeta {
    pub id: &'static str,
    pub name: &'static str,
    pub short_description: &'static str,
    pub full_description: &'static str,
    pub default_severity: Severity,
}

/// Complete registry of stable rule IDs (`LF001`–`LF499`).
pub const RULE_CATALOG: &[RuleMeta] = &[
    RuleMeta {
        id: "LF001",
        name: "BundleNotFound",
        short_description: "Asset Bundle configuration file missing or unreadable",
        full_description: "No databricks.yml or databricks.yaml file could be read at the requested path.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF002",
        name: "BundleYamlSyntax",
        short_description: "Invalid YAML syntax or schema in Asset Bundle",
        full_description: "The Asset Bundle YAML file failed structured parsing or violated expected mapping/sequence types.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF003",
        name: "BundleMissingName",
        short_description: "Missing required bundle.name field",
        full_description: "Databricks Asset Bundles require a non-empty bundle.name string.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF004",
        name: "BundleIncludeError",
        short_description: "Invalid or escaping include pattern in Asset Bundle",
        full_description: "An include glob matched no files, escaped the bundle root directory, or formed an include cycle.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF005",
        name: "BundleUnresolvedVariable",
        short_description: "Unresolved interpolation variable",
        full_description: "A ${var.*}, ${bundle.*}, or ${...} substitution could not be resolved for the active target.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF006",
        name: "BundleCyclicVariable",
        short_description: "Cyclic variable substitution",
        full_description: "Variable definitions reference each other in a cycle and cannot be interpolated.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF007",
        name: "BundleInvalidTarget",
        short_description: "Invalid or unknown target configuration",
        full_description: "The requested target does not exist, multiple targets specify default: true, or target.mode is invalid.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF008",
        name: "BundleMissingSourcePath",
        short_description: "Referenced library, notebook, or script path does not exist",
        full_description: "A pipeline library or job task path does not exist on disk relative to its declaring YAML file.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF009",
        name: "BundleInvalidSchedule",
        short_description: "Invalid Quartz cron expression or trigger configuration",
        full_description: "A job schedule quartz_cron_expression or periodic trigger interval is malformed.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF010",
        name: "BundleHardcodedSecret",
        short_description: "Hardcoded secret or token detected",
        full_description: "A credential, API token, cloud access key, private key, or plaintext secret was found in configuration or source.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF011",
        name: "BundleInvalidPipelineConfig",
        short_description: "Invalid pipeline resource configuration",
        full_description: "A pipeline resource specifies an invalid edition/channel, misses catalog/target, or enables development mode in production.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF012",
        name: "BundleInvalidJobDag",
        short_description: "Invalid job task dependency or cycle",
        full_description: "A job task depends on an unknown task_key or participates in a dependency cycle.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF013",
        name: "BundleInvalidOverride",
        short_description: "Invalid resource override or duplicate key",
        full_description: "A target resource override references an undeclared resource or defines conflicting structure.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF100",
        name: "PipelineParseError",
        short_description: "Syntax error in pipeline SQL or Python file",
        full_description: "A pipeline source file could not be tokenized or parsed cleanly.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF101",
        name: "PipelineCycle",
        short_description: "Dependency cycle detected in pipeline DAG",
        full_description: "Two or more Lakeflow / DLT datasets form a cycle and cannot be scheduled topologically.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF102",
        name: "PipelineMissingUpstream",
        short_description: "Referenced upstream table or view is missing",
        full_description: "A LIVE.*, dlt.read*, dp.read*, or Auto-CDC source references a dataset that is not defined in the pipeline.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF103",
        name: "PipelineDuplicateDataset",
        short_description: "Duplicate dataset definition in pipeline",
        full_description: "Two or more streaming tables, materialized views, or views declare the same dataset name.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF104",
        name: "PipelineOrphanDataset",
        short_description: "Unused or orphaned view or table",
        full_description: "A view or temporary dataset has no downstream consumers inside the pipeline.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF105",
        name: "PipelineStreamingMismatch",
        short_description: "Streaming read targets a non-streaming dataset",
        full_description: "STREAM(...) or read_stream(...) reads from a materialized view or batch view rather than a streaming table.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF106",
        name: "PipelineEmpty",
        short_description: "Pipeline contains no dataset definitions",
        full_description: "Configured pipeline libraries did not yield any tables, materialized views, views, or Auto-CDC flows.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF107",
        name: "ExpectationUnknownColumn",
        short_description: "Expectation references column absent from explicit SELECT projection",
        full_description: "An expectation predicate references a column name that is not present in the dataset's explicit SELECT column list.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF200",
        name: "ExpectationSyntaxError",
        short_description: "Invalid expectation constraint syntax",
        full_description: "An expectation is missing a name or predicate expression, or specifies an unsupported violation action.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF201",
        name: "ExpectationDuplicateName",
        short_description: "Duplicate expectation name on dataset",
        full_description: "Multiple expectations on the same dataset share the same name, making quality metrics ambiguous.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF202",
        name: "ExpectationContradiction",
        short_description: "Contradictory expectations on dataset",
        full_description: "Two expectations on the same dataset cannot both evaluate to true simultaneously.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF203",
        name: "ExpectationMissingFailPolicy",
        short_description: "Missing expect_or_fail on gold or PII dataset",
        full_description: "Gold-layer or PII-tagged datasets should define at least one failing expectation (expect_or_fail / ON VIOLATION FAIL UPDATE).",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF204",
        name: "ExpectationConstantPredicate",
        short_description: "Tautological or always-false expectation predicate",
        full_description: "An expectation predicate simplifies to a constant boolean (e.g. true, false, 1 = 1, 1 = 0).",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF210",
        name: "ExpectationFailViolation",
        short_description: "Dry-run expect_or_fail violation",
        full_description: "Local DataFusion dry-run found rows violating an expect_or_fail / ON VIOLATION FAIL UPDATE constraint.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF211",
        name: "ExpectationDropViolation",
        short_description: "Dry-run expect_or_drop rows dropped",
        full_description: "Local DataFusion dry-run dropped rows violating an expect_or_drop / ON VIOLATION DROP ROW constraint.",
        default_severity: Severity::Warning,
    },
    RuleMeta {
        id: "LF212",
        name: "ExpectationWarnViolation",
        short_description: "Dry-run expect violation (retained)",
        full_description: "Local DataFusion dry-run observed rows violating a retaining expect constraint.",
        default_severity: Severity::Note,
    },
    RuleMeta {
        id: "LF213",
        name: "DryRunExecutionError",
        short_description: "Local DataFusion dry-run failed for dataset",
        full_description: "A SQL transformation or expectation predicate could not execute against the provided local fixtures.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF300",
        name: "AutoCdcMissingKeys",
        short_description: "Auto-CDC flow missing keys",
        full_description: "APPLY CHANGES INTO / create_auto_cdc_flow requires a non-empty keys list.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF301",
        name: "AutoCdcMissingSequenceBy",
        short_description: "Auto-CDC flow missing sequence_by",
        full_description: "APPLY CHANGES INTO / create_auto_cdc_flow requires a sequence_by column or struct expression.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF302",
        name: "AutoCdcInvalidScdType",
        short_description: "Auto-CDC invalid stored_as_scd_type",
        full_description: "stored_as_scd_type must be 1 (SCD Type 1) or 2 (SCD Type 2).",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF303",
        name: "AutoCdcMissingTargetStreamingTable",
        short_description: "Auto-CDC target streaming table missing or wrong kind",
        full_description: "An Auto-CDC flow must target a declared STREAMING TABLE (create_streaming_table / CREATE STREAMING TABLE).",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF304",
        name: "AutoCdcMissingSource",
        short_description: "Auto-CDC flow missing source dataset",
        full_description: "APPLY CHANGES INTO / create_auto_cdc_flow requires a source dataset name.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF305",
        name: "AutoCdcInvalidHistoryConfig",
        short_description: "Invalid track_history configuration for SCD type",
        full_description: "TRACK HISTORY ON / track_history_column_list is only valid with SCD Type 2.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF400",
        name: "PipeSqlSyntaxError",
        short_description: "Databricks Pipe SQL syntax error",
        full_description: "pipesql-core reported a syntax error inside a Pipe Syntax (|>) query.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF401",
        name: "PipeSqlUnsupportedOperator",
        short_description: "Pipe SQL operator unsupported in Databricks SQL",
        full_description: "pipesql-core reported an operator that is not supported by the Databricks SQL pipe dialect.",
        default_severity: Severity::Error,
    },
    RuleMeta {
        id: "LF402",
        name: "SqlSyntaxError",
        short_description: "Standard SQL syntax error in pipeline query",
        full_description: "sqlparser (DatabricksDialect) reported a syntax error in a pipeline SQL query.",
        default_severity: Severity::Warning,
    },
];

/// Looks up rule metadata by stable rule ID.
pub fn lookup_rule(id: &str) -> Option<&'static RuleMeta> {
    RULE_CATALOG.iter().find(|r| r.id == id)
}

/// Deterministically sorts diagnostics by severity (Error first), file, line, column, rule ID, message.
pub fn sort_diagnostics(diags: &mut [Diagnostic]) {
    diags.sort_by(|a, b| {
        b.severity
            .cmp(&a.severity)
            .then_with(|| a.location.cmp(&b.location))
            .then_with(|| a.rule_id.cmp(&b.rule_id))
            .then_with(|| a.message.cmp(&b.message))
    });
}

/// Returns `true` if any diagnostic meets or exceeds the `fail_on` threshold.
pub fn has_blocking(diags: &[Diagnostic], fail_on: FailOn) -> bool {
    diags.iter().any(|d| fail_on.matches(d.severity))
}
