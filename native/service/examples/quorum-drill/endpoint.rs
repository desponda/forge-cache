//! A stable IPv4 client address with one deliberately interrupted backend.
//! Only fresh TCP connections can use the standby. The test relay never
//! buffers, interprets or retries application operations.
use super::{
    COMMAND, Drill, ROUTER_A, ROUTER_B, bind, endpoint_check, health_check,
    process::{Result, invalid, owns_listener},
    relay::Relay,
};
use std::{
    io::{ErrorKind, Read, Write},
    time::{Duration, Instant},
};

impl Drill<'_> {
    pub(super) fn switch_endpoint(&mut self, primary: u16, standby: u16) -> Result<()> {
        for (slot, port) in [(ROUTER_A, primary), (ROUTER_B, standby)] {
            if !owns_listener(self.fleet.pid(slot)?, port)? {
                return Err(invalid("endpoint router does not own its announced port"));
            }
        }
        let mut relay = Relay::start(primary, standby)?;
        let control = bind(0)?;
        control.set_nonblocking(true)?;
        let mut command = self.root.command(&self.tools.probe);
        command
            .arg("endpoint")
            .arg(relay.port().to_string())
            .arg(control.local_addr()?.port().to_string());
        let mut switched = None;
        let result = self
            .fleet
            .command_poll(
                "stable quorum endpoint",
                command,
                Duration::from_secs(65),
                |fleet| {
                    if switched.is_some() {
                        return Ok(());
                    }
                    let mut client = match control.accept() {
                        Ok((socket, peer)) if peer.ip().is_loopback() => socket,
                        Ok(_) => return Err(invalid("expected loopback control peer")),
                        Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(()),
                        Err(e) => return Err(e),
                    };
                    let bound = Some(Duration::from_secs(1));
                    client.set_read_timeout(bound)?;
                    client.set_write_timeout(bound)?;
                    let mut ready = [0; 6];
                    client.read_exact(&mut ready)?;
                    if &ready != b"ready\n" {
                        return Err(invalid("expected completed pre-switch verification"));
                    }
                    let before = relay.totals();
                    let start = Instant::now();
                    relay.switch()?;
                    // The same live probe now loses its only connection. It cannot
                    // report recovery through a reconnected primary or a fresh client.
                    fleet.stop(ROUTER_A)?;
                    if !owns_listener(fleet.pid(ROUTER_B)?, standby)? {
                        return Err(invalid("lost the standby router during switch"));
                    }
                    client.write_all(b"go\n")?;
                    switched = Some((before, start.elapsed().as_micros()));
                    Ok(())
                },
            )?
            .success_stdout()?;
        let (before, switch_us) = switched.ok_or_else(|| invalid("missing failover barrier"))?;
        let after = relay.totals();
        let receipt = endpoint_check::verify(&result, relay.port(), before, after)?;
        println!(
            "quorum-endpoint {}",
            serde_json::json!({
                "client": receipt, "switch_us": switch_us, "before": before, "after": after,
            })
        );
        Ok(())
    }

    pub(super) fn check_owners(&mut self, owners: [u16; 3], offline: Option<usize>) -> Result<()> {
        let mut command = self.root.command(&self.tools.forge);
        command.arg("quorum-health").arg(&self.config);
        let bytes = self
            .fleet
            .command("quorum-health", command, COMMAND)?
            .stdout_for_exit(i32::from(offline.is_some()))?;
        health_check::verify(&bytes, owners, offline)?;
        println!(
            "quorum-health-receipt {}",
            String::from_utf8_lossy(&bytes).trim()
        );
        Ok(())
    }
}
