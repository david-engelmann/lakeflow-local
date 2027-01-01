//! Databricks Asset Bundles (`databricks.yml`) parser, interpolator, secret scrubber,
//! and shared diagnostic types for `lakeflow-local`.
//!
//! ```
//! let token = format!("dapi{}", "a1b2c3d4".repeat(4));
//! let scrubbed = lakeflow_bundle::scrub_secrets(&format!("auth={token}"));
//! assert!(!scrubbed.contains(&token));
//! assert!(scrubbed.contains("[REDACTED_DATABRICKS_TOKEN]"));
//! ```

pub mod bundle;
pub mod cron_check;
pub mod diagnostic;
pub mod policy;
pub mod secret;

pub use bundle::{
    BundleError, BundleLoadOptions, BundlePlan, FieldDiff, JobResource, JobTask, LibrarySpec,
    LoadedBundle, PipelineResource, PlanDiff, ResolvedTarget, ResourceDiff, diff_bundle_plans,
    load_and_validate_bundle,
};
pub use diagnostic::{
    Diagnostic, Location, RuleMeta, Severity, lookup_rule, normalize_path, sort_diagnostics,
};
pub use policy::{
    ExpectationsPolicy, InlineIgnores, PolicyConfig, PolicyError, RulesPolicy, apply_policy,
    load_policy,
};
pub use secret::{
    SecretFinding, compile_static_regex, redact_json_secrets, scan_secrets_in_text, scrub_secrets,
};
