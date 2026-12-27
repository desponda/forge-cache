use super::{Fields, Report, amount_text, html, ratio_text};
use serde_json::{Value, json};
use std::io::{self, Write};

#[derive(PartialEq, Eq)]
pub(super) struct Scope {
    pub(super) corpus_id: String,
    pub(super) client_profile: String,
    pub(super) acknowledgements: u64,
}

impl Scope {
    pub(super) fn parse(value: &Value) -> Result<Self, String> {
        let fields = Fields::read(
            Some(value),
            "scope",
            &["corpus_id", "client_profile", "acknowledgements"],
        )?;
        let identifier = |key| {
            fields
                .0
                .get(key)
                .and_then(Value::as_str)
                .filter(|label| {
                    (1..=128).contains(&label.len())
                        && label.bytes().all(|byte| byte.is_ascii_graphic())
                })
                .map(str::to_owned)
                .ok_or_else(|| {
                    format!(
                        "{key} must contain 1–128 printable ASCII characters without whitespace"
                    )
                })
        };
        let acknowledgements = fields.integer("acknowledgements")?;
        if !(1..=3).contains(&acknowledgements) {
            return Err("acknowledgements must be 1, 2 or 3".into());
        }
        Ok(Self {
            corpus_id: identifier("corpus_id")?,
            client_profile: identifier("client_profile")?,
            acknowledgements,
        })
    }

    pub(super) fn json(&self) -> Value {
        json!({
            "corpus_id": self.corpus_id,
            "client_profile": self.client_profile,
            "acknowledgements": self.acknowledgements,
        })
    }
}

pub(super) struct Comparison<'a> {
    baseline: &'a Report,
    candidate: &'a Report,
    scope: &'a Scope,
    delta: Option<Delta>,
}

impl<'a> Comparison<'a> {
    pub(super) fn new(baseline: &'a Report, candidate: &'a Report) -> Result<Self, String> {
        let (Some(scope), Some(candidate_scope)) = (&baseline.scope, &candidate.scope) else {
            return Err("both windows must declare a tested scope".into());
        };
        if scope != candidate_scope {
            return Err(
                "comparison scope mismatch in corpus ID, client profile or acknowledgements".into(),
            );
        }
        if baseline.currency != candidate.currency {
            return Err("comparison currency mismatch".into());
        }
        if baseline.duration_seconds != candidate.duration_seconds {
            return Err(format!(
                "comparison window duration mismatch (baseline {} s, candidate {} s)",
                baseline.duration_seconds, candidate.duration_seconds
            ));
        }
        Ok(Self {
            baseline,
            candidate,
            scope,
            delta: Delta::between(baseline, candidate),
        })
    }

    pub(super) fn json(&self) -> Value {
        json!({
            "schema": "forge-economics-comparison-v1",
            "scope": self.scope.json(),
            "currency": self.baseline.currency,
            "baseline": self.baseline.json(),
            "candidate": self.candidate.json(),
            "candidate_minus_baseline_micros_per_success": self.delta.as_ref().map(Delta::json),
        })
    }

    pub(super) fn write_html(&self, out: &mut impl Write) -> io::Result<()> {
        html::write_report(
            out,
            self.baseline,
            Some((self.candidate, self.delta.as_ref())),
        )
    }

    pub(super) fn write_text(&self, out: &mut impl Write) -> io::Result<()> {
        writeln!(
            out,
            "Matched scope  {} corpus, {} client, {} acknowledgements",
            self.scope.corpus_id, self.scope.client_profile, self.scope.acknowledgements
        )?;
        for (label, report) in [("Baseline", self.baseline), ("Candidate", self.candidate)] {
            writeln!(
                out,
                "{label}  {} to {} Unix s, {} successful, {} failed, {} {} micros actual, {} per success",
                report.start,
                report.end,
                report.successes,
                report.failures,
                amount_text(report.spend.total),
                report.currency,
                ratio_text(report.spend.total, Some(report.successes)),
            )?;
            if let Some(devices) = &report.device_io {
                devices.write_text(report, out)?;
            }
        }
        let delta = self
            .delta
            .as_ref()
            .map_or_else(|| "unknown".into(), Delta::text);
        writeln!(
            out,
            "Candidate minus baseline  {delta} {} micros per successful build",
            self.baseline.currency
        )
    }
}

pub(super) struct Delta {
    pub(super) negative: bool,
    pub(super) numerator: u128,
    pub(super) denominator: u128,
}

impl Delta {
    fn between(baseline: &Report, candidate: &Report) -> Option<Self> {
        let baseline_successes = u128::from(baseline.successes);
        let candidate_successes = u128::from(candidate.successes);
        if baseline_successes == 0 || candidate_successes == 0 {
            return None;
        }
        // Products of two u64 values fit in u128. Carry the sign separately
        // so even a difference larger than i128::MAX remains exact.
        let baseline_numerator = u128::from(baseline.spend.total?) * candidate_successes;
        let candidate_numerator = u128::from(candidate.spend.total?) * baseline_successes;
        let numerator = baseline_numerator.abs_diff(candidate_numerator);
        let denominator = baseline_successes * candidate_successes;
        let mut a = numerator;
        let mut b = denominator;
        while b != 0 {
            (a, b) = (b, a % b);
        }
        Some(Self {
            negative: candidate_numerator < baseline_numerator,
            numerator: numerator / a,
            denominator: denominator / a,
        })
    }

    fn signed_numerator(&self) -> String {
        let sign = if self.negative { "-" } else { "" };
        format!("{sign}{}", self.numerator)
    }

    fn json(&self) -> Value {
        json!({ "numerator": self.signed_numerator(), "denominator": self.denominator.to_string() })
    }

    pub(super) fn text(&self) -> String {
        if self.denominator == 1 {
            self.signed_numerator()
        } else {
            format!("{}/{}", self.signed_numerator(), self.denominator)
        }
    }
}
