use std::{collections::HashSet, error::Error, io};

use alljoyn::{AboutAnnouncement, BusAttachment, DiscoveryEvent, FindAdvertisedNameReply};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9955".to_owned());
    let bus = BusAttachment::new();
    bus.connect_tcp(address.as_str()).await?;

    let mut announcements = bus.subscribe_about_announcements();
    bus.who_implements().await?;
    let (reply, mut discovery) = bus.find_advertised_name("").await?;
    if !matches!(
        reply,
        FindAdvertisedNameReply::Success | FindAdvertisedNameReply::AlreadyDiscovering
    ) {
        let _ = bus.cancel_who_implements().await;
        bus.disconnect().await;
        return Err(io::Error::other(format!(
            "router could not start service discovery: {reply:?}"
        ))
        .into());
    }

    println!(
        "Discovering AllJoyn services and About announcements on {address}. Press Ctrl-C to stop."
    );
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut introspected = HashSet::new();

    let discovery_result: Result<(), Box<dyn Error>> = async {
        'discovery: loop {
            tokio::select! {
                event = discovery.recv() => match event? {
                    DiscoveryEvent::FoundAdvertisedName { name, transport, name_prefix } => {
                        println!("FOUND {name} (prefix: {name_prefix:?}, transport: 0x{transport:04x})");
                    }
                    DiscoveryEvent::LostAdvertisedName { name, transport, name_prefix } => {
                        println!("LOST  {name} (prefix: {name_prefix:?}, transport: 0x{transport:04x})");
                    }
                },
                announcement = announcements.recv() => {
                    let announcement = announcement?;
                    if introspected.insert(announcement.sender.clone()) {
                        tokio::select! {
                            _ = inspect_announcement(&bus, announcement) => {},
                            result = &mut ctrl_c => {
                                result?;
                                break 'discovery;
                            }
                        }
                    }
                },
                result = &mut ctrl_c => {
                    result?;
                    break;
                }
            }
        }
        Ok(())
    }
    .await;

    let cancel_discovery = bus.cancel_find_advertised_name("").await;
    let cancel_about = bus.cancel_who_implements().await;
    bus.disconnect().await;
    discovery_result?;
    cancel_discovery?;
    cancel_about?;
    Ok(())
}

async fn inspect_announcement(bus: &BusAttachment, announcement: AboutAnnouncement) {
    println!(
        "ABOUT {} (version {}, session port {})",
        announcement.sender, announcement.version, announcement.session_port
    );
    for object in &announcement.objects {
        println!("  {}: {}", object.path, object.interfaces.join(", "));
    }

    let session_id = match bus
        .join_session(&announcement.sender, announcement.session_port)
        .await
    {
        Ok(session_id) => session_id,
        Err(error) => {
            eprintln!("JOIN FAILED {}: {error}", announcement.sender);
            return;
        }
    };

    let mut paths = HashSet::new();
    for object in announcement.objects {
        if !paths.insert(object.path.clone()) {
            continue;
        }
        let proxy = bus
            .proxy_object(&announcement.sender, &object.path)
            .with_session_id(session_id);
        match proxy.introspect().await {
            Ok(xml) => println!(
                "INTROSPECTION {} at {}:\n{xml}",
                announcement.sender, object.path
            ),
            Err(error) => {
                eprintln!(
                    "INTROSPECTION FAILED {} at {}: {error}",
                    announcement.sender, object.path
                );
            }
        }
    }

    if let Err(error) = bus.leave_session(session_id).await {
        eprintln!(
            "LEAVE SESSION FAILED {} ({session_id}): {error}",
            announcement.sender
        );
    }
}
