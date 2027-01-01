//! SARIF 2.1.0, JSON, Markdown, text, Mermaid, and DOT formatters with secret scrubbing.
//!
//! ```
//! use lakeflow_bundle::{Diagnostic, Location, Severity};
//!
//! let diag = Diagnostic::new("LF101", Severity::Error, "Cycle detected")
//!     .with_location(Location::new("src/orders.sql", 4, 1));
//! let json = lakeflow_sarif::render_sarif(&[diag], "0.1.0").unwrap();
//! let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
//! assert_eq!(parsed["version"], "2.1.0");
//! ```

pub mod graph;
pub mod report;
pub mod sarif;

pub use graph::{render_dot, render_graph_json, render_mermaid};
pub use report::{render_json, render_markdown, render_test_json, render_test_text, render_text};
pub use sarif::render_sarif;
