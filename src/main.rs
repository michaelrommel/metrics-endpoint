#[macro_use]
extern crate lazy_static;

extern crate clap;

mod http;
mod metrics;

use slog::*;
use std::{env, net::SocketAddr, process, result::Result};

#[derive(PartialEq)]
struct ExitSignal(pub &'static str);

async fn listen_for_signals() -> Result<ExitSignal, String> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut term_sig = signal(SignalKind::terminate())
            .map_err(|e| format!("could not listen for TERM signals: {}", e))?;
        let mut int_sig = signal(SignalKind::interrupt())
            .map_err(|e| format!("Could not listen for INT signal: {}", e))?;
        let mut hup_sig = signal(SignalKind::hangup())
            .map_err(|e| format!("Could not listen for HUP signal: {}", e))?;

        let sig_name = tokio::select! {
            Some(_signal) = term_sig.recv() => {
                "SIG_TERM"
            },
            Some(_signal) = int_sig.recv() => {
                "SIG_INT"
            },
            Some(_signal) = hup_sig.recv() => {
                "SIG_HUP"
            },
        };
        Ok(ExitSignal(sig_name))
    }
}

async fn main_task() -> Result<ExitSignal, String> {
    let (shutdown_sender, http_receiver) = tokio::sync::broadcast::channel(1);
    let (http_done_sender, mut shutdown_done_received) = tokio::sync::mpsc::channel(1);

    let ftp_addr: SocketAddr = "127.0.0.1:2121"
        .parse()
        .map_err(|_| "could not parse FTP address")?;

    let addr = String::from("0.0.0.0:8080");
    tokio::spawn(async move {
        if let Err(e) = http::start(&addr, ftp_addr, http_receiver, http_done_sender).await {
            println!("HTTP Server error: {}", e)
        }
    });

    let signal = listen_for_signals().await?;
    println!("Received signal {}, shutting down...", signal.0);

    drop(shutdown_sender);

    // When every sender has gone out of scope, the recv call
    // will return with an error. We ignore the error.
    let _ = shutdown_done_received.recv().await;

    Ok(signal)
}

async fn run() -> Result<(), String> {
    // We wait for a signal (HUP, INT, TERM). If the signal is a HUP,
    // we restart, otherwise we exit the loop and the program ends.
    while main_task().await? == ExitSignal("SIG_HUP") {
        println!("Restarting on HUP");
    }
    println!("Exiting");
    Ok(())
}

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let tmp_dir = env::temp_dir();
    let tmp_dir = tmp_dir.as_path().to_str().unwrap();

    #[cfg(feature = "tokio_console")]
    {
        let console_addr: SocketAddr = "127.0.0.1"
            .parse()
            .map_err(|e| format!("could not parse tokio-console address: {}", e))
            .unwrap();

        // Convert SocketAddr to the format expected by console_subscriber
        let (ip, port) = match console_addr {
            SocketAddr::V4(addr) => (addr.ip().octets(), addr.port()),
            SocketAddr::V6(_) => {
                eprintln!("Error: tokio-console only supports IPv4 addresses");
                process::exit(1);
            }
        };

        console_subscriber::ConsoleLayer::builder()
            // set the address the server is bound to
            .server_addr((ip, port))
            // ... other configurations ...
            .init();
    }

    if let Err(e) = run().await {
        eprintln!("\nError: {}", e);
        process::exit(1);
    };
}
