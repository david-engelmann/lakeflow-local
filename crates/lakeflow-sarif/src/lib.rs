//! SARIF 2.1.0, JSON, Markdown, text, Mermaid, and DOT formatters with secret scrubbing.

pub mod graph;
pub mod report;
pub mod sarif;

pub use graph::{render_dot, render_graph_json, render_mermaid};
pub use report::{render_json, render_markdown, render_test_json, render_test_text, render_text};
pub use sarif::render_sarif;
