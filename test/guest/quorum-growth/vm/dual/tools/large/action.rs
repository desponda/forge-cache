//! Fixture-specific REAPI ActionResult encoding and verification.
use super::{FILE, Result, SIDECAR, field, integer, invalid};

pub(super) fn encode() -> Vec<u8> {
    let mut message = Vec::new();
    for (blob, path, executable) in [(FILE, b"release.bin", 1), (SIDECAR, b"release.map", 0)] {
        let mut output = Vec::new();
        field(&mut output, 0x0a, path);
        field(&mut output, 0x12, &blob.digest());
        integer(&mut output, 0x20, executable);
        field(&mut message, 0x12, &output);
    }
    field(&mut message, 0x32, &SIDECAR.digest());
    message
}

pub(super) fn verify(message: &[u8]) -> Result<()> {
    if message.len() > 1024 {
        return Err(invalid("action result exceeds fixture bound").into());
    }
    let mut result = Wire(message);
    let mut files = [false; 2];
    let mut stdout = false;
    while let Some((tag, value)) = result.next()? {
        match (tag, value) {
            (0x12, Value::Bytes(file)) => {
                let slot = output(file)?;
                if std::mem::replace(&mut files[slot], true) {
                    return Err(invalid("duplicate action output").into());
                }
            }
            (0x32, Value::Bytes(bytes)) if !stdout => {
                if digest(bytes)? != (SIDECAR.sha.as_bytes(), SIDECAR.size as u64) {
                    return Err(invalid("wrong action stdout digest").into());
                }
                stdout = true;
            }
            _ => return Err(invalid("unexpected or duplicate action result field").into()),
        }
    }
    if files != [true; 2] || !stdout {
        return Err(invalid("incomplete action result").into());
    }
    Ok(())
}

fn output(message: &[u8]) -> Result<usize> {
    let mut file = Wire(message);
    let (mut path, mut key, mut executable) = (None, None, None);
    while let Some((tag, value)) = file.next()? {
        match (tag, value) {
            (0x0a, Value::Bytes(value)) if path.is_none() => path = Some(value),
            (0x12, Value::Bytes(value)) if key.is_none() => key = Some(digest(value)?),
            (0x20, Value::Integer(value @ 0..=1)) if executable.is_none() => {
                executable = Some(value == 1);
            }
            _ => return Err(invalid("unexpected or duplicate action output field").into()),
        }
    }
    let (slot, blob) = match (path, executable.unwrap_or(false)) {
        (Some(b"release.bin"), true) => (0, FILE),
        (Some(b"release.map"), false) => (1, SIDECAR),
        _ => return Err(invalid("wrong action output path or executable mode").into()),
    };
    if key != Some((blob.sha.as_bytes(), blob.size as u64)) {
        return Err(invalid("wrong action output digest or size").into());
    }
    Ok(slot)
}

fn digest(message: &[u8]) -> Result<(&[u8], u64)> {
    let mut digest = Wire(message);
    let (mut sha, mut size) = (None, None);
    while let Some((tag, value)) = digest.next()? {
        match (tag, value) {
            (0x0a, Value::Bytes(value)) if sha.is_none() => sha = Some(value),
            (0x10, Value::Integer(value)) if size.is_none() => size = Some(value),
            _ => return Err(invalid("unexpected or duplicate digest field").into()),
        }
    }
    sha.zip(size)
        .ok_or_else(|| invalid("missing digest hash or size").into())
}

pub(super) enum Value<'a> {
    Integer(u64),
    Bytes(&'a [u8]),
}

pub(super) struct Wire<'a>(pub(super) &'a [u8]);

impl<'a> Wire<'a> {
    fn integer(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..=63).step_by(7) {
            let (&byte, rest) = self
                .0
                .split_first()
                .ok_or_else(|| invalid("short protobuf varint"))?;
            self.0 = rest;
            if (shift == 63 && byte > 1) || (shift != 0 && byte == 0) {
                return Err(invalid("overflowing or noncanonical protobuf varint").into());
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 128 {
                return Ok(value);
            }
        }
        Err(invalid("invalid protobuf varint").into())
    }

    pub(super) fn next(&mut self) -> Result<Option<(u8, Value<'a>)>> {
        let Some((&tag, rest)) = self.0.split_first() else {
            return Ok(None);
        };
        self.0 = rest;
        let value = match tag & 7 {
            0 if tag != 0 && tag < 128 => Value::Integer(self.integer()?),
            2 if tag < 128 => {
                let size = usize::try_from(self.integer()?)?;
                let (data, rest) = self
                    .0
                    .split_at_checked(size)
                    .ok_or_else(|| invalid("short protobuf field"))?;
                self.0 = rest;
                Value::Bytes(data)
            }
            _ => return Err(invalid("unsupported fixture protobuf field").into()),
        };
        Ok(Some((tag, value)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn output(path: &[u8], hash: &[u8], size: usize, executable: bool) -> Vec<u8> {
        let mut key = vec![0x10];
        super::super::varint(size, &mut key);
        field(&mut key, 0x0a, hash);
        let mut file = vec![0x20, u8::from(executable)];
        field(&mut file, 0x12, &key);
        field(&mut file, 0x0a, path);
        file
    }

    fn result(files: &[&[u8]]) -> Vec<u8> {
        let mut message = Vec::new();
        field(&mut message, 0x32, &SIDECAR.digest());
        for file in files {
            field(&mut message, 0x12, file);
        }
        message
    }

    #[test]
    fn exact_action_members_survive_reordering_and_reject_substitutions() {
        let bin = output(b"release.bin", FILE.sha.as_bytes(), FILE.size, true);
        let map = output(b"release.map", SIDECAR.sha.as_bytes(), SIDECAR.size, false);
        assert!(verify(&encode()).is_ok());
        assert!(verify(&result(&[&map, &bin])).is_ok());
        for wrong in [
            output(b"release.bin", FILE.sha.as_bytes(), FILE.size + 1, true),
            output(b"release.bin", SIDECAR.sha.as_bytes(), FILE.size, true),
            output(b"release.bin", FILE.sha.as_bytes(), FILE.size, false),
            output(b"release.bad", FILE.sha.as_bytes(), FILE.size, true),
            map.clone(),
        ] {
            assert!(verify(&result(&[&wrong, &map])).is_err());
        }
        assert!(verify(&result(&[&bin, &map, &map])).is_err());
        assert!(verify(&result(&[&bin])).is_err());
        let mut bad = result(&[&bin, &map]);
        bad.pop();
        assert!(verify(&bad).is_err());
        let mut bad = encode();
        field(&mut bad, 0x32, &SIDECAR.digest());
        assert!(verify(&bad).is_err());
    }
}
