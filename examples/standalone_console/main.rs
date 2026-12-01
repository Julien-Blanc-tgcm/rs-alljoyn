//! Interactive AllJoyn console with the message router embedded in the same
//! application: the `alljoyn-router` library runs in a background task and
//! the console client talks to it over the local TCP transport, so no
//! external daemon is needed. Like the standalone router binary, the embedded
//! router enables the IP name service on `224.0.0.113:9956` so that it
//! discovers the routing nodes of the network (real `alljoyn-daemon`s
//! included) and establishes relay links to them when the console shows
//! interest in remote traffic; it binds `0.0.0.0:9955` by default so that
//! discovered peers can dial back. An optional first argument selects the
//! address the embedded router binds, and any further argument is the address
//! of a peer router to connect as a bus-to-bus relay link (`address[:port]`,
//! e.g. `192.168.1.10:9956` for a real `alljoyn-daemon`), allowing the
//! console to reach the names, services and sessions of the remote side.

use std::error::Error;
use std::time::Duration;

use alljoyn::{BusAttachment, Router};

#[path = "../alljoyn_console/app.rs"]
mod app;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let bind_address = args
        .first()
        .map(|address| address.as_str())
        .unwrap_or("0.0.0.0:9955");
    let router = Router::bind(bind_address).await?;
    let address = router.local_addr()?;

    match router.enable_discovery().await {
        Ok(()) => println!("Name service enabled on 224.0.0.113:9956."),
        Err(error) => eprintln!("Name service disabled ({error})."),
    }

    for target in args.iter().skip(1) {
        match tokio::time::timeout(
            Duration::from_secs(10),
            router.connect_relay(target.as_str()),
        )
        .await
        {
            Ok(Ok(link)) => println!("Relay link established with {target} as {link}."),
            Ok(Err(error)) => eprintln!("Relay link to {target} failed: {error}"),
            Err(_) => eprintln!("Relay link to {target} timed out."),
        }
    }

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
