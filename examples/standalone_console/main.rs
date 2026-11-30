//! Interactive AllJoyn console with the message router embedded in the same
//! application: the `alljoyn-router` library runs in a background task and
//! the console client talks to it over the local TCP transport, so no
//! external daemon is needed. An optional first argument selects the address
//! the embedded router binds (by default an ephemeral port on localhost).

use std::error::Error;
use std::time::Duration;

use alljoyn::{BusAttachment, Router};

#[path = "../alljoyn_console/app.rs"]
mod app;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let bind_address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:0".to_owned());
    let router = Router::bind(bind_address.as_str()).await?;
    let address = router.local_addr()?;
    let router_task = tokio::spawn(router.run());

    let bus = BusAttachment::new();
    bus.connect_tcp(address).await?;
    bus.enable_keepalive(Duration::from_secs(10)).await?;
    println!("AllJoyn router embedded at {address}.");
    let result = app::run(bus).await;

    router_task.abort();
    let _ = router_task.await;
    result
}
