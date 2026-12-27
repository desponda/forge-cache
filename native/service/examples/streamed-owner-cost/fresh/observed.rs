//! Owner upload counters for one quiescent workload boundary.
use crate::{Result, local};
use serde_json::{Map, Value};
use std::net::SocketAddr;

const FIELDS: [&str; 8] = [
    "upload_direct_calls_total",
    "upload_queued_calls_total",
    "upload_flushes_total",
    "upload_failed_flushes_total",
    "upload_queue_wait_nanoseconds_total",
    "upload_service_nanoseconds_total",
    "mixed_upload_flushes_total",
    "mixed_upload_stream_calls_total",
];
const REQUIRED: usize = 6;

pub(super) async fn observe(address: SocketAddr) -> Result<Value> {
    let SocketAddr::V4(address) = address else {
        return Err("owner inventory must use IPv4 loopback".into());
    };
    if !address.ip().is_loopback() || address.port() == 0 {
        return Err("owner inventory must use a nonzero IPv4 loopback endpoint".into());
    }
    parse(&local::metrics(address, false).await?)
}

fn parse(body: &str) -> Result<Value> {
    if !body.ends_with('\n') {
        return Err("unterminated owner metrics body".into());
    }
    let mut samples = [None; FIELDS.len()];
    let mut types = [false; FIELDS.len()];
    for line in body.lines() {
        let trimmed = line.trim_start();
        let (sample, declaration) = match trimmed.strip_prefix("# TYPE ") {
            Some(metric) => (metric, true),
            None => (trimmed, false),
        };
        let Some(metric) = sample.strip_prefix("forge_cache_") else {
            continue;
        };
        let name_end = metric
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == ':'))
            .unwrap_or(metric.len());
        let (name, tail) = metric.split_at(name_end);
        let Some(index) = FIELDS.iter().position(|&field| field == name) else {
            continue;
        };
        if trimmed != line {
            return Err(format!("malformed owner metric {name}").into());
        }
        if declaration {
            if tail != " counter" || std::mem::replace(&mut types[index], true) {
                return Err(format!("malformed or duplicate owner metric type {name}").into());
            }
            continue;
        }
        let digits = tail
            .strip_prefix(' ')
            .filter(|digits| {
                !digits.is_empty()
                    && digits.bytes().all(|byte| byte.is_ascii_digit())
                    && (digits.len() == 1 || !digits.starts_with('0'))
            })
            .ok_or_else(|| format!("malformed owner metric {name}"))?;
        if samples[index].replace(digits.parse::<u64>()?).is_some() {
            return Err(format!("duplicate owner metric {name}").into());
        }
    }
    for (index, name) in FIELDS.iter().enumerate() {
        if samples[index].is_none() && (index < REQUIRED || types[index]) {
            return Err(format!("missing owner metric {name}").into());
        }
    }
    if samples[REQUIRED].is_some() != samples[REQUIRED + 1].is_some() {
        return Err("partial mixed owner metrics".into());
    }
    Ok(Value::Object(
        FIELDS
            .into_iter()
            .zip(samples)
            .map(|(key, value)| (key.to_owned(), Value::from(value)))
            .collect::<Map<_, _>>(),
    ))
}

// Each passing run submitted exactly half its uploads over each protocol.
// The historical control has no mixed series. A single-lane candidate can
// legitimately execute every write directly, with no mixed opportunities.
pub(crate) fn consistent(v: &Value) -> bool {
    let batch = (super::COUNT / 2) as u64;
    let (Some(direct), Some(queued), Some(flushes)) = (
        v[FIELDS[0]].as_u64(),
        v[FIELDS[1]].as_u64(),
        v[FIELDS[2]].as_u64(),
    ) else {
        return false;
    };
    if direct.checked_add(queued) != Some(batch)
        || flushes < direct + u64::from(queued > 0)
        || flushes > batch
        || v[FIELDS[3]] != 0
    {
        return false;
    }
    match (v[FIELDS[6]].as_u64(), v[FIELDS[7]].as_u64()) {
        (None, None) => v[FIELDS[6]].is_null() && v[FIELDS[7]].is_null(),
        (Some(groups), Some(streams)) => {
            groups <= flushes - direct
                && groups <= streams
                && streams <= groups * 3
                && streams <= batch
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attempt_totals_match_the_rpc_mix_or_refuse_the_evidence() {
        let mut sample = parse(CONTROL).unwrap();
        assert!(!consistent(&sample));
        sample[FIELDS[0]] = 0.into();
        sample[FIELDS[1]] = 1600.into();
        sample[FIELDS[2]] = 800.into();
        assert!(consistent(&sample));
        sample[FIELDS[6]] = 600.into();
        sample[FIELDS[7]] = 1200.into();
        assert!(consistent(&sample));
        sample[FIELDS[6]] = 100.into();
        assert!(!consistent(&sample));
        sample[FIELDS[6]] = 900.into();
        assert!(!consistent(&sample));
        sample[FIELDS[6]] = 600.into();
        sample[FIELDS[3]] = 1.into();
        assert!(!consistent(&sample));
    }

    const CONTROL: &str = concat!(
        "# TYPE forge_cache_upload_direct_calls_total counter\n",
        "forge_cache_upload_direct_calls_total 7\n",
        "forge_cache_upload_queued_calls_total 12\n",
        "forge_cache_upload_flushes_total 9\n",
        "forge_cache_upload_failed_flushes_total 0\n",
        "forge_cache_upload_queue_wait_nanoseconds_total 18446744073709551615\n",
        "forge_cache_upload_service_nanoseconds_total 1000\n",
        "forge_cache_bytestream_reads_total{role=\"origin\"} 0\n",
    );

    #[test]
    fn historical_and_mixed_metrics_are_distinct() {
        let control = parse(CONTROL).unwrap();
        assert_eq!(control.as_object().unwrap().len(), 8);
        assert_eq!(control["upload_direct_calls_total"], 7);
        assert_eq!(control["upload_queued_calls_total"], 12);
        assert_eq!(control["upload_flushes_total"], 9);
        assert_eq!(control["upload_failed_flushes_total"], 0);
        assert_eq!(control["upload_queue_wait_nanoseconds_total"], u64::MAX);
        assert_eq!(control["upload_service_nanoseconds_total"], 1000);
        assert!(control["mixed_upload_flushes_total"].is_null());
        assert!(control["mixed_upload_stream_calls_total"].is_null());

        let mixed = parse(&format!(
            "{CONTROL}# TYPE forge_cache_mixed_upload_flushes_total counter\n\
             forge_cache_mixed_upload_stream_calls_total 4\n\
             forge_cache_mixed_upload_flushes_total 2\n"
        ))
        .unwrap();
        assert_eq!(mixed["mixed_upload_flushes_total"], 2);
        assert_eq!(mixed["mixed_upload_stream_calls_total"], 4);
    }

    #[test]
    fn missing_partial_duplicate_or_malformed_samples_fail() {
        assert!(parse(CONTROL.trim_end()).is_err());
        assert!(parse(&CONTROL.replace("forge_cache_upload_flushes_total 9\n", "")).is_err());
        for extra in [
            "forge_cache_upload_flushes_total 9\n",
            "forge_cache_upload_flushes_total{lane=\"a\"} 9\n",
            "forge_cache_upload_flushes_total 9 1\n",
            "forge_cache_upload_flushes_total 18446744073709551616\n",
            "forge_cache_upload_flushes_total\t9\n",
            "forge_cache_mixed_upload_flushes_total 0\n",
            "forge_cache_mixed_upload_stream_calls_total 0\n",
            "# TYPE forge_cache_mixed_upload_flushes_total counter\n",
            "# TYPE forge_cache_upload_direct_calls_total counter\n",
            "forge_cache_mixed_upload_flushes_total +5\nforge_cache_mixed_upload_stream_calls_total 5\n",
        ] {
            assert!(parse(&format!("{CONTROL}{extra}")).is_err(), "{extra}");
        }
    }
}
