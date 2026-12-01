//! Headless receive, for testing an inbound transfer without the app window.
//!
//! Starts the service visible to everyone, accepts the first transfer offered,
//! and prints each state it goes through until it ends. Files land in the
//! given directory.
//!
//! ```sh
//! cargo run --release -p rqs_lib --example ble_recv -- /path/to/downloads [seconds]
//! ```
//!
//! The optional second argument is how long to leave the transfer waiting
//! before accepting it, as a person would. A phone's Quick Share sheet takes
//! it off Wi-Fi while it is open and lets it back on once a connection starts,
//! so an instant accept offers the Wi-Fi upgrade before the phone can take it.
//!
//! Exits 0 when the transfer finished and 1 for any other ending.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{anyhow, Context};
use rqs_lib::channel::{ChannelAction, ChannelDirection, ChannelMessage};
use rqs_lib::{State, Visibility, RQS};

#[tokio::main]
async fn main() -> Result<ExitCode, anyhow::Error> {
    let mut args = std::env::args().skip(1);
    let Some(downloads) = args.next() else {
        return Err(anyhow!(
            "usage: ble_recv <directory to save into> [seconds before accepting]"
        ));
    };
    let accept_after = match args.next() {
        Some(seconds) => Duration::from_secs(
            seconds
                .parse()
                .context("the time before accepting is a whole number of seconds")?,
        ),
        None => Duration::ZERO,
    };

    if std::env::var("RUST_LOG").is_err() {
        std::env::set_var(
            "RUST_LOG",
            "DEBUG,mdns_sd=ERROR,polling=ERROR,neli=ERROR,bluez_async=ERROR,bluer=ERROR",
        );
    }
    tracing_subscriber::fmt::init();

    let mut rqs = RQS::new(Visibility::Visible, None, Some(PathBuf::from(downloads)));
    let (_send, _nearby_alerts) = rqs.run().await?;
    let mut states = rqs.message_sender.subscribe();
    println!("ble_recv: visible, waiting for a transfer");

    let finished = loop {
        let message = states.recv().await.context("the service stopped")?;
        if message.direction != ChannelDirection::LibToFront {
            continue;
        }
        let Some(state) = message.state else {
            continue;
        };
        println!("ble_recv: state {state:?}");
        match state {
            State::WaitingForUserConsent => {
                // The person this stands in for, reading the prompt.
                tokio::time::sleep(accept_after).await;
                println!("ble_recv: accepting {}", message.id);
                rqs.message_sender
                    .send(ChannelMessage {
                        id: message.id,
                        direction: ChannelDirection::FrontToLib,
                        action: Some(ChannelAction::AcceptTransfer),
                        ..Default::default()
                    })
                    .map_err(|e| anyhow!("could not accept the transfer: {e}"))?;
            }
            State::Finished => break true,
            State::Disconnected | State::Rejected | State::Cancelled => break false,
            _ => {}
        }
    };

    rqs.stop().await;
    Ok(if finished {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
