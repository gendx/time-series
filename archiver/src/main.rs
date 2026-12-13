#![forbid(unsafe_code)]

mod config;
mod database;
mod logger;
mod parser;
mod series;
mod util;

use anyhow::Result;
use config::{CONFIG_FILE, LOG_DIR};
use futures::StreamExt;
use log::{error, info};
use logger::Logger;
use series::Timeseries;
use signal_hook::consts::signal::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};
use signal_hook_tokio::Signals;
use tokio::sync::broadcast;
use tokio::task::JoinSet;
use tokio::time::Instant;

#[tokio::main]
async fn main() -> Result<()> {
    Logger::new(LOG_DIR).init()?;
    info!("Starting service");

    loop {
        let (tx_cancel, rx_cancel) = broadcast::channel(1);
        drop(rx_cancel);

        let config = config::get_config(CONFIG_FILE)?;
        let now = Instant::now();
        let mut set = JoinSet::new();
        for (id, source) in config.sources.iter().enumerate() {
            match Timeseries::new(id, source.clone(), now, tx_cancel.subscribe()) {
                Ok(mut series) => {
                    set.spawn(async move { series.run().await });
                }
                Err(e) => {
                    error!("Failed to create time series {:?}: {e:?}", source.title);
                }
            }
        }

        let signals = Signals::new([SIGHUP, SIGTERM, SIGINT, SIGQUIT])?;
        let handle = signals.handle();
        let signals_task = tokio::spawn(handle_signals(signals, tx_cancel));

        let mut panicked = false;
        while let Some(result) = set.join_next().await {
            if result.is_err() {
                error!("Task panicked: {result:?}");
                panicked = true;
            }
        }
        if panicked {
            break;
        }

        // Terminate the signal stream.
        handle.close();
        match signals_task.await? {
            SignalStatus::Reload => continue,
            SignalStatus::Stop => break,
        }
    }

    info!("Stopping service, bye!");
    Ok(())
}

enum SignalStatus {
    Reload,
    Stop,
}

async fn handle_signals(mut signals: Signals, tx_cancel: broadcast::Sender<()>) -> SignalStatus {
    if let Some(signal) = signals.next().await {
        let signal_str = match signal {
            SIGHUP => "SIGHUP",
            SIGINT => "SIGINT",
            SIGQUIT => "SIGQUIT",
            SIGTERM => "SIGTERM",
            _ => unreachable!(),
        };
        info!("Received signal: {}", signal_str);
        match signal {
            SIGHUP => {
                // TODO: validate new configuration upfront and ignore reload if
                // invalid.
                info!("Reloading configuration");
                if let Err(e) = tx_cancel.send(()) {
                    error!("Failed to send cancellation signal on channel: {:?}", e);
                }
                SignalStatus::Reload
            }
            SIGTERM | SIGINT | SIGQUIT => {
                info!("Shutting down, waiting for all tasks to complete...");
                if let Err(e) = tx_cancel.send(()) {
                    error!("Failed to send cancellation signal on channel: {:?}", e);
                }
                SignalStatus::Stop
            }
            _ => unreachable!(),
        }
    } else {
        SignalStatus::Stop
    }
}
