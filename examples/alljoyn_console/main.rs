//! Interactive AllJoyn console connected to an external router daemon
//! (for example the one started with `cargo run -p alljoyn-router --bin
//! alljoyn-router`), given as the optional first argument.

use std::error::Error;
use std::time::Duration;

use alljoyn::BusAttachment;

mod app;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9955".to_owned());
    let bus = BusAttachment::new();
    bus.connect_tcp(address.as_str()).await?;
    bus.enable_keepalive(Duration::from_secs(10)).await?;
    println!("Connected to AllJoyn router at {address}.");
    app::run(bus).await
}
