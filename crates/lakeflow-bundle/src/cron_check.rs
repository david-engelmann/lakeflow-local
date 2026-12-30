//! Quartz cron expression validator for Databricks job schedules.
//!
//! Databricks Asset Bundles use 6- or 7-field Quartz cron syntax:
//! `seconds minutes hours day-of-month month day-of-week [year]`.

use std::str::FromStr;

/// Validates a Databricks Quartz cron expression.
///
/// Returns `Ok(())` when valid, or an explanatory error message when malformed.
pub fn validate_quartz_cron(expr: &str) -> Result<(), String> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 6 && fields.len() != 7 {
        return Err(format!(
            "expected 6 or 7 Quartz cron fields (sec min hour dom month dow [year]), got {}",
            fields.len()
        ));
    }

    // Standard `cron` crate accepts 6- or 7-field Quartz syntax; check `?` rule too.
    let dom = fields[3];
    let dow = fields[5];
    if dom != "?" && dow != "?" {
        return Err(
            "Quartz cron requires '?' in either day-of-month (field 4) or day-of-week (field 6)"
                .to_string(),
        );
    }
    if dom == "?" && dow == "?" {
        return Err(
            "Quartz cron cannot specify '?' in both day-of-month and day-of-week".to_string(),
        );
    }

    // Reject obvious invalid numeric/range tokens before handing to `cron`.
    validate_field(fields[0], 0, 59, "seconds")?;
    validate_field(fields[1], 0, 59, "minutes")?;
    validate_field(fields[2], 0, 23, "hours")?;
    if let Some(year) = fields.get(6) {
        validate_field(year, 1970, 2099, "year")?;
    }

    // If neither field uses L/W/#, cross-verify with the `cron` crate parser.
    let has_quartz_special = fields
        .iter()
        .any(|f| f.contains('L') || f.contains('W') || f.contains('#'));
    if !has_quartz_special && cron::Schedule::from_str(expr).is_err() {
        return Err(format!("invalid Quartz cron expression '{expr}'"));
    }

    Ok(())
}

fn validate_field(field: &str, min: u32, max: u32, label: &str) -> Result<(), String> {
    if field == "*" {
        return Ok(());
    }
    for part in field.split(',') {
        let base = if let Some((left, step)) = part.split_once('/') {
            let step_val: u32 = step
                .parse()
                .map_err(|_| format!("invalid step '{step}' in {label} field '{field}'"))?;
            if step_val == 0 || step_val > max.saturating_add(1) {
                return Err(format!(
                    "step '{step}' out of range in {label} field '{field}'"
                ));
            }
            left
        } else {
            part
        };

        if base == "*" {
            continue;
        }
        if let Some((start_s, end_s)) = base.split_once('-') {
            let start: u32 = start_s
                .parse()
                .map_err(|_| format!("invalid range start '{start_s}' in {label}"))?;
            let end: u32 = end_s
                .parse()
                .map_err(|_| format!("invalid range end '{end_s}' in {label}"))?;
            if start < min || end > max || start > end {
                return Err(format!(
                    "range '{base}' out of bounds ({min}..={max}) in {label}"
                ));
            }
        } else {
            let val: u32 = base
                .parse()
                .map_err(|_| format!("invalid value '{base}' in {label}"))?;
            if val < min || val > max {
                return Err(format!(
                    "value {val} out of bounds ({min}..={max}) in {label}"
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_quartz_expressions() {
        assert!(validate_quartz_cron("0 0 * * * ?").is_ok());
        assert!(validate_quartz_cron("0 15 10 ? * MON-FRI").is_ok());
        assert!(validate_quartz_cron("0 0/30 8-17 ? * * 2026").is_ok());
        assert!(validate_quartz_cron("0 0 12 L * ?").is_ok());
    }

    #[test]
    fn rejects_invalid_expressions() {
        assert!(validate_quartz_cron("0 * * * *").is_err()); // 5-field unix cron
        assert!(validate_quartz_cron("0 0 * * * *").is_err()); // missing '?'
        assert!(validate_quartz_cron("0 75 * * * ?").is_err()); // minute > 59
        assert!(validate_quartz_cron("0 0 25 * * ?").is_err()); // hour > 23
    }
}
