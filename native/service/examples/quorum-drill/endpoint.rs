//! A stable IPv4 client address with one deliberately interrupted backend.
//! Only fresh TCP connections can use the standby. The test relay never
//! buffers, interprets or retries application operations.
use super::{
    COMMAND, Drill, ROUTER_A, ROUTER_B, bind, endpoint_check, health_check, mid_check,
    process::{Result, invalid, owns_listener},
    relay::Relay,
};
use std::{
    io::{ErrorKind, Read, Write},
    time::{Duration, Instant},
};

impl Drill<'_> {
    pub(super) fn switch_endpoint(
        &mut self,
        primary: u16,
        standby: u16,
        mid_read: bool,
    ) -> Result<()> {
        for (slot, port) in [(ROUTER_A, primary), (ROUTER_B, standby)] {
            if !owns_listener(self.fleet.pid(slot)?, port)? {
                return Err(invalid("endpoint router does not own its announced port"));
            }
        }
        let mut relay = if mid_read {
            Relay::start_mid_read(primary, standby)?
        } else {
            Relay::start(primary, standby)?
        };
        let control = bind(0)?;
        control.set_nonblocking(true)?;
        let mut command = self.root.command(&self.tools.probe);
        command
            .arg(if mid_read {
                "endpoint-mid-read"
            } else {
                "endpoint"
            })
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
                    let expected: &[u8] = if mid_read {
                        b"prefix 65536\n"
                    } else {
                        b"ready\n"
                    };
                    let mut ready = [0; 13];
                    client.read_exact(&mut ready[..expected.len()])?;
                    if &ready[..expected.len()] != expected {
                        return Err(invalid("missing pre-switch verification"));
                    }
                    let before = relay.totals();
                    if mid_read && !matches!(before, [(1, 1.., 65536..=98304), (0, 0, 0)]) {
                        return Err(invalid(
                            "unexpected relay state at the verified read prefix",
                        ));
                    }
                    let start = Instant::now();
                    relay.switch()?;
                    // The same live probe now loses its only connection. It cannot
                    // report recovery through a reconnected primary or a fresh client.
                    fleet.stop(ROUTER_A)?;
                    if mid_read {
                        // Discard any unsent tail. Do not let a buffered complete
                        // response reach the client after primary process loss.
                        relay.cut_primary()?;
                    }
                    if !owns_listener(fleet.pid(ROUTER_B)?, standby)? {
                        return Err(invalid("lost the standby router during switch"));
                    }
                    client.write_all(if mid_read { b"switched\n" } else { b"go\n" })?;
                    switched = Some((before, start.elapsed().as_micros()));
                    Ok(())
                },
            )?
            .success_stdout()?;
        let (before, switch_us) = switched.ok_or_else(|| invalid("missing failover barrier"))?;
        let after = relay.totals();
        let receipt = if mid_read {
            mid_check::verify(&result, relay.port(), before, after)?
        } else {
            endpoint_check::verify(&result, relay.port(), before, after)?
        };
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
