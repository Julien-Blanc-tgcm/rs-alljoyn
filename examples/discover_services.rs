use std::{error::Error, io};

use alljoyn::{BusAttachment, DiscoveryEvent, FindAdvertisedNameReply};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9955".to_owned());
    let bus = BusAttachment::new();
    bus.connect_tcp(address.as_str()).await?;

    let (reply, mut discovery) = bus.find_advertised_name("").await?;
    if !matches!(
        reply,
        FindAdvertisedNameReply::Success | FindAdvertisedNameReply::AlreadyDiscovering
    ) {
        bus.disconnect().await;
        return Err(io::Error::other(format!(
            "router could not start service discovery: {reply:?}"
        ))
        .into());
    }

    println!("Discovering all advertised services on {address}. Press Ctrl-C to stop.");
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            event = discovery.recv() => match event? {
                DiscoveryEvent::FoundAdvertisedName { name, transport, name_prefix } => {
                    println!("FOUND {name} (prefix: {name_prefix:?}, transport: 0x{transport:04x})");
                }
                DiscoveryEvent::LostAdvertisedName { name, transport, name_prefix } => {
                    println!("LOST  {name} (prefix: {name_prefix:?}, transport: 0x{transport:04x})");
                }
            },
            result = &mut ctrl_c => {
                result?;
                break;
            }
        }
    }

    bus.cancel_find_advertised_name("").await?;
    bus.disconnect().await;
    Ok(())
}
