//! Integer capacity planning. PB and TB are decimal, and KiB is binary.
#![forbid(unsafe_code)]

#[path = "capacity/replication.rs"]
mod replication;

use std::{
    env,
    io::{self, Write},
};

const PB: u128 = 1_000_000_000_000_000;
const TB: u128 = 1_000_000_000_000;
const KIB: u128 = 1024;
const CHUNKS_KIB: [u128; 4] = [16, 64, 128, 256];
const USAGE: &str = "usage: capacity [PB [COPIES [TB_PER_NODE [FILL_PERCENT]]]]";

struct Geometry {
    payload: u128,
    chunk: u128,
    index_entry: u128,
    copies: u128,
    node: u128,
    fill_percent: u128,
}

impl Default for Geometry {
    fn default() -> Self {
        Self {
            payload: PB,
            chunk: 128 * KIB,
            index_entry: 64,
            copies: 3,
            node: 32 * TB,
            fill_percent: 75,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Plan {
    chunks: u128,
    index: u128,
    replicated: u128,
    nodes: u128,
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

fn plan(geometry: &Geometry) -> io::Result<Plan> {
    let Geometry {
        payload,
        chunk,
        index_entry,
        copies,
        node,
        fill_percent,
    } = *geometry;
    if [payload, chunk, index_entry, copies, node, fill_percent].contains(&0) {
        return Err(invalid("expected positive integers"));
    }
    if fill_percent > 100 {
        return Err(invalid("fill percentage exceeds 100"));
    }
    let chunks = payload.div_ceil(chunk);
    let index = chunks
        .checked_mul(index_entry)
        .ok_or_else(|| invalid("index bytes overflow u128"))?;
    let bytes_per_copy = payload
        .checked_add(index)
        .ok_or_else(|| invalid("bytes per copy overflow u128"))?;
    let replicated = copies
        .checked_mul(bytes_per_copy)
        .ok_or_else(|| invalid("replicated bytes overflow u128"))?;

    // Divide first and carry the remainder to preserve floor rounding. With
    // fill <= 100 both terms and their sum fit in the original node size.
    let usable = (node / 100) * fill_percent + (node % 100) * fill_percent / 100;
    if usable == 0 {
        return Err(invalid("no usable bytes per node"));
    }
    let nodes = replicated.div_ceil(usable).max(copies);
    Ok(Plan {
        chunks,
        index,
        replicated,
        nodes,
    })
}

fn arguments(args: &[&str]) -> io::Result<[u128; 4]> {
    if args.len() > 4 {
        return Err(invalid(USAGE));
    }
    let mut values = [1, 3, 32, 75];
    for (arg, value) in args.iter().zip(&mut values) {
        if arg.is_empty() || arg.len() > 39 || !arg.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid("expected positive decimal integers fitting u128"));
        }
        *value = arg
            .parse()
            .map_err(|_| invalid("capacity input overflows u128"))?;
    }
    Ok(values)
}

fn table(args: &[&str], mut output: impl Write) -> io::Result<()> {
    let [pb, copies, tb, fill_percent] = arguments(args)?;
    let payload = pb
        .checked_mul(PB)
        .ok_or_else(|| invalid("payload PB overflows u128 bytes"))?;
    let node = tb
        .checked_mul(TB)
        .ok_or_else(|| invalid("node TB overflows u128 bytes"))?;

    // Refuse an invalid model before printing any of the table.
    let rows: Vec<_> = CHUNKS_KIB
        .into_iter()
        .map(|kib| {
            let row = plan(&Geometry {
                payload,
                chunk: kib * KIB,
                copies,
                node,
                fill_percent,
                ..Geometry::default()
            })?;
            Ok::<_, io::Error>((kib, row))
        })
        .collect::<io::Result<_>>()?;

    writeln!(
        output,
        "Model only | unique PB, copies, TB/node, target fill % {pb} {copies} {tb} {fill_percent}"
    )?;
    writeln!(
        output,
        "mean KiB | unique chunks | index bytes per copy | replicated bytes | min nodes"
    )?;
    for (kib, row) in rows {
        writeln!(
            output,
            "{kib} | {} | {} | {} | {}",
            row.chunks, row.index, row.replicated, row.nodes
        )?;
    }
    output.flush()
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(5).collect();
    let args: Vec<_> = args
        .iter()
        .map(|arg| {
            arg.to_str()
                .ok_or_else(|| invalid("expected decimal arguments"))
        })
        .collect::<io::Result<_>>()?;
    let output = io::stdout().lock();
    if let ["--compare", rest @ ..] = args.as_slice() {
        replication::run(rest, output)
    } else {
        table(&args, output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_pb_includes_replicated_index_and_capacity_headroom() {
        assert_eq!(
            plan(&Geometry::default()).unwrap(),
            Plan {
                chunks: 7_629_394_532,
                index: 488_281_250_048,
                replicated: 3_001_464_843_750_144,
                nodes: 126,
            }
        );
    }

    #[test]
    fn each_copy_needs_its_own_node() {
        let tiny = Geometry {
            payload: 1,
            ..Geometry::default()
        };
        assert_eq!(plan(&tiny).unwrap().nodes, 3);
    }

    #[test]
    fn rounds_partial_chunks_and_nodes_above_safe_js_precision() {
        let result = plan(&Geometry {
            payload: (1 << 60) + 1,
            chunk: 1024,
            node: 4096,
            fill_percent: 100,
            ..Geometry::default()
        })
        .unwrap();
        assert_eq!(result.chunks, (1 << 50) + 1);
        assert!((result.nodes - 1) * 4096 < result.replicated);
        assert!(result.nodes * 4096 >= result.replicated);
    }

    #[test]
    fn rejects_invalid_geometry_and_unrepresentable_totals() {
        let max = u128::MAX;
        for geometry in [
            Geometry {
                fill_percent: 101,
                ..Geometry::default()
            },
            Geometry {
                copies: 0,
                ..Geometry::default()
            },
            Geometry {
                chunk: 0,
                ..Geometry::default()
            },
            Geometry {
                node: 1,
                ..Geometry::default()
            },
            Geometry {
                payload: max,
                chunk: 1,
                ..Geometry::default()
            },
            Geometry {
                payload: max,
                chunk: max,
                index_entry: 1,
                ..Geometry::default()
            },
            Geometry {
                payload: max / 2,
                ..Geometry::default()
            },
        ] {
            assert!(plan(&geometry).is_err());
        }
    }

    #[test]
    fn rounding_and_full_fill_are_exact_at_u128_boundary() {
        let result = plan(&Geometry {
            payload: u128::MAX - 1,
            chunk: u128::MAX,
            index_entry: 1,
            copies: 1,
            node: u128::MAX,
            fill_percent: 100,
        })
        .unwrap();
        assert_eq!(result.replicated, u128::MAX);
        assert_eq!(result.nodes, 1);

        let result = plan(&Geometry {
            payload: 150,
            chunk: 150,
            index_entry: 1,
            copies: 1,
            node: 101,
            fill_percent: 75,
        })
        .unwrap();
        assert_eq!(result.nodes, 3);
    }

    #[test]
    fn prints_same_decimal_table_and_no_partial_output_on_error() {
        let mut output = Vec::new();
        table(&[], &mut output).unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(
            output
                .starts_with("Model only | unique PB, copies, TB/node, target fill % 1 3 32 75\n")
        );
        assert!(output.contains("128 | 7629394532 | 488281250048 | 3001464843750144 | 126\n"));
        assert_eq!(output.lines().count(), 6);

        let max = u128::MAX.to_string();
        for args in [
            vec!["2", "0"],
            vec!["1", "3", "32", "101"],
            vec!["1", "3", "32", "75", "extra"],
            vec!["-1"],
            vec!["1.5"],
            vec![&max],
            vec!["1", "3", &max],
        ] {
            let mut rejected = Vec::new();
            assert!(table(&args, &mut rejected).is_err(), "{args:?}");
            assert!(rejected.is_empty(), "{args:?}");
        }
    }
}
