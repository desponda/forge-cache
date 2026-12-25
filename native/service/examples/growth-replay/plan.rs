use super::*;
use oracle::Placement;
use serde_json::json;
use std::{collections::BTreeSet, fs::File, io::Read as _};

const PANELS: [usize; 3] = [0, 1, 2];
const PROFILES: [&str; 2] = ["uniform", "prefix"];
const OBJECTS: usize = 24;
const PAGE: usize = 16;
const LIMIT: Duration = Duration::from_secs(60);

struct Entry {
    blob: Blob,
    profile: &'static str,
    panel: usize,
    units: usize,
    residents: Vec<usize>,
}

fn entry(
    initial: usize,
    generation: usize,
    profile: &'static str,
    panel: usize,
    index: usize,
    map: &Placement,
) -> Result<Entry> {
    let hot = profile == "prefix" && index % 4 != 3;
    let size = match profile {
        "uniform" => [1024, 4096, 16384][index % 3],
        _ if hot => 16384,
        _ => 1024,
    };
    for nonce in 0..256 {
        let label = format!(
            "forge-growth-shape-v1/{initial}/{generation}/{profile}/{panel}/{index}/{nonce}"
        );
        let blob = Blob::new(&label, size);
        if !hot || blob.bucket() % 8 == 3 * panel {
            let residents = vec![map.route(&blob.key)];
            return Ok(Entry {
                blob,
                profile,
                panel,
                units: if hot { 32 } else { 1 },
                residents,
            });
        }
    }
    Err("fixture rejected all 256 nonces".into())
}

#[derive(Default)]
struct Totals {
    objects: usize,
    bytes: usize,
    units: usize,
}

fn totals<'a>(items: impl IntoIterator<Item = &'a Entry>) -> Totals {
    let mut counts = Totals::default();
    for item in items {
        counts.objects += 1;
        counts.bytes += item.blob.data.len();
        counts.units += item.units;
    }
    counts
}

impl Totals {
    fn json(&self) -> Value {
        json!({"objects": self.objects, "logicalBytes": self.bytes})
    }
}

fn shares(values: &[f64]) -> Value {
    let lo = values.iter().copied().fold(f64::INFINITY, f64::min);
    let hi = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    json!([lo, hi])
}

fn panels(items: &[Entry], placement: &Placement, incoming: Option<&Placement>) -> Vec<Value> {
    PROFILES.iter().map(|&profile| {
        let mut byte_shares = Vec::new();
        let mut read_shares = Vec::new();
        let mut moving_shares = Vec::new();
        let samples: Vec<_> = PANELS.iter().map(|&seed| {
            let entries: Vec<_> = items.iter().filter(|item| item.profile == profile && item.panel == seed).collect();
            let all = totals(entries.iter().copied());
            let by_group: Vec<_> = (0..placement.weights().len()).map(|group| {
                totals(entries.iter().copied().filter(|item| placement.route(&item.blob.key) == group))
            }).collect();
            let by_group_json: Vec<_> = by_group.iter().map(|counts|
                json!({"objects":counts.objects, "logicalBytes":counts.bytes, "readUnits":counts.units})
            ).collect();
            let byte_share = by_group.iter().map(|group| group.bytes).max().unwrap() as f64 / all.bytes as f64;
            let read_share = by_group.iter().map(|group| group.units).max().unwrap() as f64 / all.units as f64;
            byte_shares.push(byte_share);
            read_shares.push(read_share);
            let moving = incoming.map(|next| totals(entries.iter().copied()
                .filter(|item| next.route(&item.blob.key) == placement.weights().len())));
            let moving_share = moving.as_ref().map(|counts| {
                let share = counts.bytes as f64 / all.bytes as f64;
                moving_shares.push(share);
                share
            });
            json!({
                "seed":seed, "objects":all.objects, "logicalBytes":all.bytes, "byGroup":by_group_json,
                "moving":moving.as_ref().map(Totals::json), "maxGroupByteShare":byte_share,
                "maxGroupReadShare":read_share, "movingByteShare":moving_share,
            })
        }).collect();
        json!({
            "profile":profile, "samples":samples, "minMaxGroupByteShare":shares(&byte_shares),
            "minMaxGroupReadShare":shares(&read_shares),
            "minMaxMovingByteShare":incoming.map(|_| shares(&moving_shares))
        })
    }).collect()
}

fn read_small(path: &Path) -> Result<Vec<u8>> {
    const MAX: u64 = 8192;
    let mut bytes = Vec::new();
    let file = File::open(path)?;
    require(
        file.metadata()?.is_file(),
        format_args!("expected a regular file at {}", path.display()),
    )?;
    file.take(MAX + 1).read_to_end(&mut bytes)?;
    require(
        bytes.len() as u64 <= MAX,
        format_args!("oversized placement file {}", path.display()),
    )?;
    Ok(bytes)
}

fn verify_committed(action: &Path, history: &[Placement]) -> Result<()> {
    if history.len() == 1 {
        return Ok(());
    }
    let members = read_small(&action.join("members.v1"))?;
    require(
        members.starts_with(b"forge-members-v2\0") && members.len() >= 17 + 32,
        "invalid committed membership envelope",
    )?;
    let (data, recorded_hash) = members.split_at(members.len() - 32);
    let mut hash = Sha256::new();
    hash.update(read_small(&action.join("placement.v1"))?);
    hash.update(data);
    for placement in history {
        for weight in placement.weights() {
            hash.update(weight.to_le_bytes());
        }
        let table: Vec<u8> = (0..BUCKETS)
            .map(|id| placement.route(&bucket_key(id)) as u8)
            .collect();
        hash.update(table);
    }
    require(
        &hash.finalize()[..] == recorded_hash,
        "committed placement history differs from oracle",
    )
}

fn bucket_key(id: usize) -> [u8; 32] {
    let mut key = [0; 32];
    key[..2].copy_from_slice(&(id as u16).to_le_bytes());
    key
}

async fn inspect(lab: &Lab<'_>, history: &[Placement], ports: &[u16]) -> Result<()> {
    let mut command = lab.command();
    command.arg("inspect-cluster").arg(&lab.action);
    let (output, _) = lab.report(command, LIMIT).await?;
    let current = history.last().unwrap();
    let mut expected = format!("generation={}", history.len());
    for (group, ((triple, weight), count)) in triples(ports)
        .iter()
        .zip(current.weights())
        .zip(current.bucket_counts())
        .enumerate()
    {
        expected.push_str(&format!(
            "\ngroup={group} ports={triple} weight={weight} buckets={count}"
        ));
    }
    require(
        output == expected,
        format_args!("inspection {output:?}, expected {expected:?}"),
    )?;
    verify_committed(&lab.action, history)
}

struct Trajectory {
    initial: usize,
    history: Vec<Placement>,
    items: Vec<Entry>,
    digests: BTreeSet<[u8; 32]>,
    generations: Vec<Value>,
}

impl Trajectory {
    fn new(initial: usize) -> Result<Self> {
        Ok(Self {
            initial,
            history: vec![Placement::initial(initial)?],
            items: Vec::new(),
            digests: BTreeSet::new(),
            generations: Vec::new(),
        })
    }

    async fn wave(
        &mut self,
        router: &mut Server,
        owners: &mut [Server],
        ports: &[u16],
        growth: Value,
    ) -> Result<()> {
        let generation = self.history.len();
        let placement = self.history.last().unwrap();
        let mut wave = Vec::new();
        for profile in PROFILES {
            for panel in PANELS {
                for index in 0..OBJECTS {
                    let item = entry(self.initial, generation, profile, panel, index, placement)?;
                    require(
                        self.digests.insert(item.blob.key),
                        "shape fixture repeated a digest",
                    )?;
                    wave.push(item);
                }
            }
        }
        let blobs: Vec<_> = wave.iter().map(|item| &item.blob).collect();
        write(router, &blobs, PAGE).await?;
        self.items.extend(wave);
        let blobs: Vec<_> = self.items.iter().map(|item| &item.blob).collect();
        read(router, &blobs, PAGE, |_, _| true).await?;
        for (index, owner) in owners.iter_mut().enumerate() {
            read(owner, &blobs, PAGE, |i, _| {
                self.items[i].residents.contains(&(index / 3))
            })
            .await?;
        }
        let groups: Vec<_> = ports.as_chunks::<3>().0.iter().zip(placement.weights()).zip(placement.bucket_counts())
            .enumerate().map(|(group, ((ports, weight), buckets))| {
                let current = totals(self.items.iter().filter(|item| placement.route(&item.blob.key) == group));
                let resident = totals(self.items.iter().filter(|item| item.residents.contains(&group)));
                json!({
                    "ownerPorts":ports, "weight":weight, "buckets":buckets, "currentPerOwner":current.json(),
                    "residentPerOwner":resident.json(), "modeledGroupReadUnits":current.units,
                })
            }).collect();
        self.generations.push(json!({
            "generation":generation, "growth":growth, "unique":totals(&self.items).json(),
            "groups":groups, "panels":panels(&self.items, placement, None),
        }));
        Ok(())
    }

    async fn append(
        &mut self,
        lab: &Lab<'_>,
        weight: u16,
        dirs: &mut Vec<PathBuf>,
        ports: &mut Vec<u16>,
        router: Server,
        owners: Vec<Server>,
    ) -> Result<(Value, Server, Vec<Server>)> {
        let current = self.history.last().unwrap();
        let next = current.append(weight)?;
        let incoming = current.weights().len();
        let counts = next.bucket_counts();
        let released: Vec<_> = current
            .bucket_counts()
            .into_iter()
            .zip(&counts)
            .map(|(old, new)| old - new)
            .collect();
        // Compare the observable preview and recheck the committed files before writing.
        let mut command = lab.command();
        command
            .arg("plan-growth")
            .arg(&lab.action)
            .arg(weight.to_string());
        let (preview, _) = lab.report(command, LIMIT).await?;
        let expected = format!(
            "generation={} weights={:?} moved_buckets={} total_buckets={BUCKETS} from_groups={released:?}",
            self.history.len(),
            next.weights(),
            counts[incoming],
        );
        require(
            preview == expected,
            format_args!("plan {preview:?}, expected {expected:?}"),
        )?;
        inspect(lab, &self.history, ports).await?;

        let added_ports = lab.scratch_ports(&format!("port-{incoming}"))?;
        let added_dirs = lab.directories(&format!("added-{incoming}"), 3)?;
        let router_port = router.port;
        router.stop()?;
        stop_all(owners)?;

        let moves = |item: &Entry| next.route(&item.blob.key) == incoming;
        let moving = totals(self.items.iter().filter(|item| moves(item)));
        let scanned = self.items.iter().map(|item| 3 * item.residents.len()).sum();
        let by_group: Vec<_> = (0..incoming)
            .map(|group| {
                totals(
                    self.items
                        .iter()
                        .filter(|item| moves(item) && current.route(&item.blob.key) == group),
                )
                .json()
            })
            .collect();
        let growth = json!({
            "weight":weight, "releasedBucketsByGroup":released, "scannedRows":scanned,
            "moving":moving.json(), "threeCopyLogicalBytes":3 * moving.bytes,
            "movedAgainObjects":self.items.iter().filter(|item| moves(item) && item.residents.len() > 1).count(),
            "movingByGroup":by_group, "inputPanels":panels(&self.items, current, Some(&next))
        });

        let mut command = lab.command();
        command
            .arg("grow")
            .arg(&lab.action)
            .arg(weight.to_string())
            .arg(triple(&added_ports))
            .args(&*dirs)
            .args(&added_dirs);
        let (output, _) = lab.report(command, LIMIT).await?;
        let expected = growth_report(
            self.history.len() + 1,
            scanned,
            moving.objects,
            moving.bytes,
            moving.objects,
        );
        require(
            output == expected,
            format_args!("growth report {output:?}, expected {expected:?}"),
        )?;

        for item in self.items.iter_mut().filter(|item| moves(item)) {
            item.residents.push(incoming);
        }
        self.history.push(next);
        dirs.extend(added_dirs);
        ports.extend(added_ports);
        inspect(lab, &self.history, ports).await?;
        let owners = lab.owners(dirs, ports, false)?;
        let router = lab.router(router_port, ports)?;
        Ok((growth, router, owners))
    }
}

async fn case(binary: &Path, initial: usize, weights: [u16; 3]) -> Result<Value> {
    let lab = Lab::new(binary, true)?;
    let mut dirs = lab.directories("owner", initial * 3)?;
    let mut owners = lab.owners(&dirs, &[], false)?;
    let mut ports: Vec<_> = owners.iter().map(|owner| owner.port).collect();
    let mut router = lab.router(0, &ports)?;
    let mut trial = Trajectory::new(initial)?;

    inspect(&lab, &trial.history, &ports).await?;
    trial
        .wave(&mut router, &mut owners, &ports, Value::Null)
        .await?;
    for weight in weights {
        let growth;
        (growth, router, owners) = trial
            .append(&lab, weight, &mut dirs, &mut ports, router, owners)
            .await?;
        trial.wave(&mut router, &mut owners, &ports, growth).await?;
    }
    require(
        trial.generations.iter().any(|row| {
            row["growth"]["movedAgainObjects"]
                .as_u64()
                .is_some_and(|count| count > 0)
        }),
        "shape fixture must revisit historical assignments",
    )?;
    router.stop()?;
    stop_all(owners)?;
    Ok(json!({"layout":{"initial":initial,"weights":weights}, "generations":trial.generations}))
}

pub(super) async fn run(binary: &Path) -> Result<Value> {
    require(
        Placement::initial(2)?.append(1)?.bucket_counts() == [21846, 21845, 21845],
        "tie-breaking oracle differs from the historical fixture",
    )?;
    let first = case(binary, 2, [1, 7, 2]).await?;
    let second = case(binary, 4, [5, 5, 23]).await?;
    Ok(json!({
        "workload":"native-growth-shape-v1",
        "objectsPerPanelPerGeneration":OBJECTS, "seeds":PANELS, "destinationCopies":3,
        "layouts":[first,second]
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uniform_and_hot_prefix_match_the_versioned_fixture() {
        let map = Placement::initial(2).unwrap();
        let uniform = entry(2, 1, "uniform", 0, 0, &map).unwrap();
        let hot = entry(2, 1, "prefix", 1, 0, &map).unwrap();
        assert_eq!(
            uniform.blob.digest.hash,
            "2ba29a553ca4ea482edf10fbd09a3a5230d5e057d48cbfdcd43799cdd1b9d59f"
        );
        assert_eq!(
            hot.blob.digest.hash,
            "5bfb0ef428719639be69aa2d1c9bc56464d25c975c092d1a20c6099c77013aca"
        );
        assert_eq!(hot.blob.bucket() % 8, 3);
        assert_eq!((uniform.units, hot.units), (1, 32));
    }
}
