//! Headless BLE send, for testing the Bluetooth path without the app window.
//!
//! Starts the service and discovery, waits for a BLE receiver whose name
//! contains the given text, sends it one file, and prints each state the
//! transfer goes through until it ends. The phone has to be showing its Quick
//! Share receive screen and be off the network, or it is found over mDNS and
//! never listed over BLE.
//!
//! ```sh
//! cargo run --release -p rqs_lib --example ble_send -- Pixel /path/to/file
//! ```
//!
//! Exits 0 when the transfer finished and 1 for any other ending.

use std::process::ExitCode;

use anyhow::{anyhow, Context};
use rqs_lib::{EndpointInfo, OutboundPayload, SendInfo, State, RQS};
use tokio::sync::broadcast;

/// The first BLE receiver discovery reports whose name contains `wanted`.
async fn find_receiver(
    found: &mut broadcast::Receiver<EndpointInfo>,
    wanted: &str,
) -> Result<EndpointInfo, anyhow::Error> {
    loop {
        let endpoint = found.recv().await.context("discovery stopped")?;
        let named = endpoint
            .name
            .as_deref()
            .is_some_and(|name| name.contains(wanted));
        if named && endpoint.ip.as_deref() == Some("ble") {
            return Ok(endpoint);
        }
    }
}

#[tokio::main]
async fn main() -> Result<ExitCode, anyhow::Error> {
    let mut args = std::env::args().skip(1);
    let (Some(wanted), Some(file)) = (args.next(), args.next()) else {
        return Err(anyhow!("usage: ble_send <part of the phone's name> <file>"));
    };

    if std::env::var("RUST_LOG").is_err() {
        std::env::set_var(
            "RUST_LOG",
            "DEBUG,mdns_sd=ERROR,polling=ERROR,neli=ERROR,bluez_async=ERROR,bluer=ERROR",
        );
    }
    tracing_subscriber::fmt::init();

    let mut rqs = RQS::default();
    let (send, _nearby_alerts) = rqs.run().await?;
    let mut states = rqs.message_sender.subscribe();

    let (found_tx, mut found) = broadcast::channel(10);
    rqs.discovery(found_tx)?;

    println!("ble_send: looking for a BLE receiver named like {wanted:?}");
    let endpoint = find_receiver(&mut found, &wanted).await?;
    let address = endpoint.port.clone().unwrap_or_default();
    let name = endpoint.name.clone().unwrap_or_default();
    println!("ble_send: found {name} at {address}, sending {file}");

    send.send(SendInfo {
        id: endpoint.id.clone(),
        name,
        addr: format!("ble:{address}"),
        ob: OutboundPayload::Files(vec![file]),
    })
    .await
    .context("the service stopped taking sends")?;

    let finished = loop {
        let message = states.recv().await.context("the service stopped")?;
        let Some(state) = message.state else {
            continue;
        };
        println!("ble_send: state {state:?}");
        match state {
            State::Finished => break true,
            State::Disconnected | State::Rejected | State::Cancelled => break false,
            _ => {}
        }
    };

    // Discovery runs on its own token, and `stop` waits for every task.
    rqs.stop_discovery();
    rqs.stop().await;
    Ok(if finished {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
