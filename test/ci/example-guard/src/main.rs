use std::{env, error::Error, fs::File, io::Read};

fn main() -> Result<(), Box<dyn Error>> {
    let path = env::args_os().nth(1).ok_or("expected service manifest")?;
    let mut manifest = String::new();
    const LIMIT: u64 = 1 << 20;
    if File::open(path)?
        .take(LIMIT + 1)
        .read_to_string(&mut manifest)?
        > LIMIT as usize
    {
        return Err("service manifest exceeds 1 MiB".into());
    }
    let table = manifest.parse::<toml::Table>()?;
    let Some(examples) = table.get("example") else {
        return Ok(());
    };
    for row in examples.as_array().ok_or("expected example array")? {
        let target = row.as_table().ok_or("expected example table")?;
        if let Some(flag) = target.get("harness")
            && flag.as_bool() != Some(true)
        {
            let name = target
                .get("name")
                .and_then(|n| n.as_str())
                .unwrap_or("unknown");
            return Err(format!("custom example harness: {name}").into());
        }
    }
    Ok(())
}
