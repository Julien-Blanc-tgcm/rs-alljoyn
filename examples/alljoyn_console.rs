use std::{
    collections::{HashMap, HashSet},
    error::Error,
    io::{self, Write},
    time::Duration,
};

use alljoyn::{
    parse_signature, AboutAnnouncement, BusAttachment, BusError, DiscoveryEvent,
    FindAdvertisedNameReply, HeaderField, Message, MessageType, RemoteError, RemoteErrorKind,
    SignatureType, StandardErrorKind, Value,
};
use alljoyn_introspection::{parse as parse_introspection, ArgumentDirection, Method, Node};
use serde_json::{json, Map, Number, Value as JsonValue};
use tokio::io::{AsyncBufReadExt, BufReader};

const SERVICE_CHECK_TIMEOUT: Duration = Duration::from_secs(1);
const SIGNAL_MATCH_TIMEOUT: Duration = Duration::from_secs(2);
const SERVICE_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

struct Service {
    announcement: AboutAnnouncement,
    advertised_names: HashSet<String>,
    session_id: Option<u32>,
    objects: Vec<RemoteObject>,
}

struct SignalMonitor {
    sender: String,
    interface: String,
    match_rule: String,
}

struct RemoteObject {
    path: String,
    introspection: Option<Node>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9955".to_owned());
    let bus = BusAttachment::new();
    bus.connect_tcp(address.as_str()).await?;
    bus.enable_keepalive(Duration::from_secs(10)).await?;

    let mut announcements = bus.subscribe_about_announcements();
    bus.who_implements().await?;
    let (discovery_reply, mut discovery) = bus.find_advertised_name("").await?;
    if !matches!(
        discovery_reply,
        FindAdvertisedNameReply::Success | FindAdvertisedNameReply::AlreadyDiscovering
    ) {
        let _ = bus.cancel_who_implements().await;
        bus.disconnect().await;
        return Err(io::Error::other(format!(
            "router could not start service discovery: {discovery_reply:?}"
        ))
        .into());
    }

    println!("Connected to AllJoyn router at {address}.");
    println!("Type 'help' for commands. About announcements populate the service list.");
    let input = BufReader::new(tokio::io::stdin());
    let mut lines = input.lines();
    let mut services = Vec::<Service>::new();
    let result = run_console(
        &bus,
        &mut lines,
        &mut announcements,
        &mut discovery,
        &mut services,
    )
    .await;

    let cancel_discovery = bus.cancel_find_advertised_name("").await;
    let cancel_about = bus.cancel_who_implements().await;
    bus.disconnect().await;
    if let Err(error) = result {
        if matches!(
            error.downcast_ref::<BusError>(),
            Some(BusError::ConnectionClosed)
        ) {
            let reason = bus
                .last_error()
                .unwrap_or_else(|| "router closed the connection".to_owned());
            return Err(io::Error::other(format!("AllJoyn connection closed: {reason}")).into());
        }
        return Err(error);
    }
    cancel_discovery?;
    cancel_about?;
    Ok(())
}

async fn run_console(
    bus: &BusAttachment,
    lines: &mut tokio::io::Lines<BufReader<tokio::io::Stdin>>,
    announcements: &mut alljoyn::AboutAnnouncementReceiver,
    discovery: &mut alljoyn::DiscoveryReceiver,
    services: &mut Vec<Service>,
) -> Result<(), Box<dyn Error>> {
    let mut name_owners = HashMap::<String, String>::new();
    let mut owner_names = HashMap::<String, HashSet<String>>::new();
    let mut unresolved_advertisements = HashSet::<String>::new();
    let mut monitors = Vec::<SignalMonitor>::new();
    let mut incoming = bus.subscribe();
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        print!("alljoyn> ");
        io::stdout().flush()?;
        tokio::select! {
            line = lines.next_line() => {
                match line? {
                    Some(line) => {
                        if !handle_command(
                            bus,
                            &line,
                            services,
                            &mut name_owners,
                            &mut owner_names,
                            &mut monitors,
                        )
                        .await
                        {
                            break;
                        }
                    }
                    None => break,
                }
            }
            announcement = announcements.recv() => {
                let announcement = announcement?;
                register_announcement(announcement, &owner_names, services);
            }
            event = discovery.recv() => {
                match event? {
                    DiscoveryEvent::FoundAdvertisedName { name, .. } => {
                        match get_name_owner(bus, &name).await {
                            Ok(owner) => {
                                println!("\nFound advertised name {name} (owner {owner}).");
                                unresolved_advertisements.remove(&name);
                                name_owners.insert(name.clone(), owner.clone());
                                let names = owner_names.entry(owner.clone()).or_default();
                                names.insert(name.clone());
                                for service in services.iter_mut() {
                                    if service.announcement.sender == owner {
                                        service.advertised_names.insert(name.clone());
                                    }
                                }
                            }
                            // AllJoyn-advertised names are not always visible to
                            // the router's D-Bus GetNameOwner implementation,
                            // especially when the service lives on another
                            // routing node.
                            Err(BusError::RemoteError(error))
                                if error.error_name == "org.freedesktop.DBus.Error.NameHasNoOwner" =>
                            {
                                remember_unresolved_advertisement(
                                    &name,
                                    &mut unresolved_advertisements,
                                );
                            }
                            Err(error) => {
                                eprintln!("\nCould not resolve advertised name {name}: {error}");
                                remember_unresolved_advertisement(
                                    &name,
                                    &mut unresolved_advertisements,
                                );
                            }
                        }
                    }
                    DiscoveryEvent::LostAdvertisedName { name, .. } => {
                        handle_lost_advertisement(
                            bus,
                            &name,
                            &mut name_owners,
                            &mut owner_names,
                            services,
                            &mut unresolved_advertisements,
                            &mut monitors,
                        )
                        .await;
                    }
                }
            }
            message = incoming.recv() => {
                match message {
                    Ok(message) => trace_monitored_signal(&monitors, &message),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                        eprintln!("\nMissed {count} bus messages while monitoring signals.");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err(BusError::IncomingClosed.into());
                    }
                }
            }
            result = &mut ctrl_c => {
                result?;
                println!();
                break;
            }
        }
    }
    remove_all_monitors(bus, &mut monitors).await;
    Ok(())
}

async fn handle_command(
    bus: &BusAttachment,
    line: &str,
    services: &mut Vec<Service>,
    name_owners: &mut HashMap<String, String>,
    owner_names: &mut HashMap<String, HashSet<String>>,
    monitors: &mut Vec<SignalMonitor>,
) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return true;
    }
    let mut words = trimmed.split_whitespace();
    match words.next().unwrap_or_default() {
        "help" => print_help(),
        "list" => {
            list_services(bus, services, name_owners, owner_names).await;
            remove_monitors_for_missing_services(bus, services, monitors).await;
        }
        "inspect" | "methods" => match words.next().and_then(|index| index.parse::<usize>().ok()) {
            Some(index) if index > 0 && index <= services.len() => {
                inspect_service(bus, &mut services[index - 1]).await;
            }
            _ => eprintln!("Usage: inspect <service-number>"),
        },
        "call" => {
            if let Err(error) = call_command(bus, trimmed, services).await {
                eprintln!("Call failed: {error}");
            }
        }
        "monitor" => {
            let service_index = words.next().and_then(|index| index.parse::<usize>().ok());
            let interface = words.next();
            if let (Some(index), Some(interface)) = (service_index, interface) {
                if words.next().is_some() {
                    eprintln!("Usage: monitor <service-number> <interface>");
                } else if index == 0 || index > services.len() {
                    eprintln!("No service with number {index}.");
                } else if let Err(error) =
                    start_monitor(bus, &mut services[index - 1], index, interface, monitors).await
                {
                    eprintln!("Could not start signal monitor: {error}");
                }
            } else {
                eprintln!("Usage: monitor <service-number> <interface>");
            }
        }
        "unmonitor" => {
            let service_index = words.next().and_then(|index| index.parse::<usize>().ok());
            let interface = words.next();
            if let (Some(index), Some(interface)) = (service_index, interface) {
                if words.next().is_some() {
                    eprintln!("Usage: unmonitor <service-number> <interface>");
                } else if index == 0 || index > services.len() {
                    eprintln!("No service with number {index}.");
                } else {
                    stop_monitor(
                        bus,
                        &services[index - 1].announcement.sender,
                        interface,
                        monitors,
                    )
                    .await;
                }
            } else {
                eprintln!("Usage: unmonitor <service-number> <interface>");
            }
        }
        "quit" | "exit" => return false,
        command => eprintln!("Unknown command {command:?}. Type 'help' for help."),
    }
    true
}

async fn start_monitor(
    bus: &BusAttachment,
    service: &mut Service,
    service_index: usize,
    interface: &str,
    monitors: &mut Vec<SignalMonitor>,
) -> Result<(), BusError> {
    let match_rule = signal_match_rule(&service.announcement.sender, interface)?;
    if !service
        .announcement
        .objects
        .iter()
        .any(|object| object.interfaces.iter().any(|name| name == interface))
    {
        return Err(BusError::InvalidSignalSubscription(
            "service does not announce this interface",
        ));
    }

    if monitors.iter().any(|monitor| {
        monitor.sender == service.announcement.sender && monitor.interface == interface
    }) {
        println!(
            "Already monitoring {interface} on service {}.",
            service.announcement.sender
        );
        return Ok(());
    }

    if !service_is_active(bus, service).await? {
        return Err(BusError::InvalidRouterReply(
            "service is no longer reachable",
        ));
    }

    set_signal_match(bus, &match_rule, true).await?;
    monitors.push(SignalMonitor {
        sender: service.announcement.sender.clone(),
        interface: interface.to_owned(),
        match_rule: match_rule.clone(),
    });

    if service.session_id.is_none() {
        let join_result = tokio::time::timeout(
            SERVICE_JOIN_TIMEOUT,
            bus.join_session(
                &service.announcement.sender,
                service.announcement.session_port,
            ),
        )
        .await
        .map_err(|_| BusError::Timeout)
        .and_then(|result| result);
        match join_result {
            Ok(session_id) => service.session_id = Some(session_id),
            Err(error) => {
                monitors.pop();
                if let Err(cleanup_error) = set_signal_match(bus, &match_rule, false).await {
                    eprintln!("Could not remove failed signal match: {cleanup_error}");
                }
                return Err(error);
            }
        }
    }

    println!(
        "Monitoring {interface} on service {} (number {service_index}).",
        service.announcement.sender
    );
    Ok(())
}

async fn stop_monitor(
    bus: &BusAttachment,
    sender: &str,
    interface: &str,
    monitors: &mut Vec<SignalMonitor>,
) {
    let Some(index) = monitors
        .iter()
        .position(|monitor| monitor.sender == sender && monitor.interface == interface)
    else {
        eprintln!("No monitor for {interface} on service {sender}.");
        return;
    };
    let monitor = monitors.remove(index);
    match set_signal_match(bus, &monitor.match_rule, false).await {
        Ok(()) => println!("Stopped monitoring {interface} on service {sender}."),
        Err(error) => eprintln!(
            "Stopped local monitoring for {interface} on {sender}, but could not remove the router match: {error}"
        ),
    }
}

async fn remove_monitors_for_owner(
    bus: &BusAttachment,
    owner: &str,
    monitors: &mut Vec<SignalMonitor>,
) {
    let mut index = 0;
    while index < monitors.len() {
        if monitors[index].sender != owner {
            index += 1;
            continue;
        }
        let monitor = monitors.remove(index);
        if let Err(error) = set_signal_match(bus, &monitor.match_rule, false).await {
            eprintln!(
                "Could not remove signal match for {} on {owner}: {error}",
                monitor.interface
            );
        }
    }
}

async fn remove_monitors_for_missing_services(
    bus: &BusAttachment,
    services: &[Service],
    monitors: &mut Vec<SignalMonitor>,
) {
    let mut index = 0;
    while index < monitors.len() {
        if services
            .iter()
            .any(|service| service.announcement.sender == monitors[index].sender)
        {
            index += 1;
            continue;
        }
        let monitor = monitors.remove(index);
        if let Err(error) = set_signal_match(bus, &monitor.match_rule, false).await {
            eprintln!(
                "Could not remove signal match for {} on {}: {error}",
                monitor.interface, monitor.sender
            );
        }
    }
}

async fn remove_all_monitors(bus: &BusAttachment, monitors: &mut Vec<SignalMonitor>) {
    while let Some(monitor) = monitors.pop() {
        if let Err(error) = set_signal_match(bus, &monitor.match_rule, false).await {
            eprintln!(
                "Could not remove signal match for {} on {}: {error}",
                monitor.interface, monitor.sender
            );
        }
    }
}

async fn set_signal_match(
    bus: &BusAttachment,
    match_rule: &str,
    add: bool,
) -> Result<(), BusError> {
    let member = if add { "AddMatch" } else { "RemoveMatch" };
    let values = bus
        .proxy_object("org.freedesktop.DBus", "/org/freedesktop/DBus")
        .call_method_with_timeout(
            "org.freedesktop.DBus",
            member,
            "s",
            &[Value::String(match_rule.to_owned())],
            SIGNAL_MATCH_TIMEOUT,
        )
        .await?;
    if !values.is_empty() {
        return Err(BusError::InvalidRouterReply(
            "signal match operation returned unexpected values",
        ));
    }
    Ok(())
}

fn signal_match_rule(sender: &str, interface: &str) -> Result<String, BusError> {
    if !is_valid_interface_name(interface) {
        return Err(BusError::InvalidSignalSubscription(
            "invalid interface name",
        ));
    }
    let valid_sender = sender.strip_prefix(':').is_some_and(|name| {
        !name.is_empty()
            && name.split('.').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            })
    });
    if !valid_sender {
        return Err(BusError::InvalidSignalSubscription(
            "invalid unique sender name",
        ));
    }
    Ok(format!(
        "type='signal',interface='{interface}',sender='{sender}'"
    ))
}

fn is_valid_interface_name(name: &str) -> bool {
    let parts: Vec<_> = name.split('.').collect();
    parts.len() >= 2
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().enumerate().all(|(index, byte)| {
                    if index == 0 {
                        byte.is_ascii_alphabetic() || byte == b'_'
                    } else {
                        byte.is_ascii_alphanumeric() || byte == b'_'
                    }
                })
        })
}

fn trace_monitored_signal(monitors: &[SignalMonitor], message: &Message) {
    if message.message_type != MessageType::Signal {
        return;
    }
    let Some(HeaderField::Sender(sender)) = message.field(7) else {
        return;
    };
    let Some(HeaderField::Path(path)) = message.field(1) else {
        return;
    };
    let Some(HeaderField::Interface(interface)) = message.field(2) else {
        return;
    };
    let Some(HeaderField::Member(member)) = message.field(3) else {
        return;
    };
    let signature = match message.field(8) {
        Some(HeaderField::Signature(signature)) => signature.as_str(),
        _ => "",
    };

    if !monitors
        .iter()
        .any(|monitor| signal_matches_monitor(monitor, message))
    {
        return;
    }

    match message.decode_body() {
        Ok(arguments) => println!(
            "\n[signal] {sender} {path} {interface}.{member} ({signature}) {arguments:?}"
        ),
        Err(error) => eprintln!(
            "\n[signal] {sender} {path} {interface}.{member} ({signature}); body decode failed: {error}"
        ),
    }
}

fn signal_matches_monitor(monitor: &SignalMonitor, message: &Message) -> bool {
    message.message_type == MessageType::Signal
        && matches!(message.field(7), Some(HeaderField::Sender(sender)) if sender == &monitor.sender)
        && matches!(message.field(2), Some(HeaderField::Interface(interface)) if interface == &monitor.interface)
}

fn print_help() {
    println!(
        "Commands:\n\
         list\n\
         inspect <service-number>\n\
         call <service-number> <object-path> <interface.method> [JSON-argument-array]\n\
         monitor <service-number> <interface>\n\
         unmonitor <service-number> <interface>\n\
         help\n\
         quit"
    );
    println!(
        "Examples:\n\
         inspect 1\n\
         call 1 /org/example/Service org.example.Service.Echo [\"hello\"]\n\
         monitor 1 org.example.Service"
    );
}

async fn list_services(
    bus: &BusAttachment,
    services: &mut Vec<Service>,
    name_owners: &mut HashMap<String, String>,
    owner_names: &mut HashMap<String, HashSet<String>>,
) {
    remove_unreachable_services(bus, services, name_owners, owner_names).await;
    print_services(services);
}

async fn remove_unreachable_services(
    bus: &BusAttachment,
    services: &mut Vec<Service>,
    name_owners: &mut HashMap<String, String>,
    owner_names: &mut HashMap<String, HashSet<String>>,
) {
    let mut index = 0;
    while index < services.len() {
        match service_is_active(bus, &services[index]).await {
            Ok(true) => index += 1,
            Ok(false) => {
                let service = services.remove(index);
                forget_owner(
                    &service.announcement.sender,
                    name_owners,
                    owner_names,
                    services,
                );
                println!(
                    "\nService {} is no longer reachable; removed from the list.",
                    service.announcement.sender
                );
            }
            Err(error) => {
                eprintln!(
                    "\nCould not check service {}; keeping it in the list: {error}",
                    services[index].announcement.sender
                );
                index += 1;
            }
        }
    }
}

fn print_services(services: &[Service]) {
    if services.is_empty() {
        println!("No active services found.");
        return;
    }
    for (index, service) in services.iter().enumerate() {
        let advertised_names = if service.advertised_names.is_empty() {
            String::new()
        } else {
            format!(
                ", advertised as {}",
                service
                    .advertised_names
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        println!(
            "{}. {} (session port {}, {}{})",
            index + 1,
            service.announcement.sender,
            service.announcement.session_port,
            if service.session_id.is_some() {
                "session joined"
            } else {
                "not joined"
            },
            advertised_names
        );
        for object in &service.announcement.objects {
            println!("   {}: {}", object.path, object.interfaces.join(", "));
        }
    }
}

async fn inspect_service(bus: &BusAttachment, service: &mut Service) {
    if service.session_id.is_none() {
        match service_is_active(bus, service).await {
            Ok(true) => {}
            Ok(false) => {
                eprintln!(
                    "Service {} is no longer reachable; wait for a fresh discovery event.",
                    service.announcement.sender
                );
                return;
            }
            Err(error) => {
                eprintln!(
                    "Could not verify service {} before joining: {error}",
                    service.announcement.sender
                );
                return;
            }
        }
        match bus
            .join_session(
                &service.announcement.sender,
                service.announcement.session_port,
            )
            .await
        {
            Ok(session_id) => {
                println!(
                    "Joined {} with session {session_id}.",
                    service.announcement.sender
                );
                service.session_id = Some(session_id);
            }
            Err(error) => {
                eprintln!("Could not join {}: {error}", service.announcement.sender);
                return;
            }
        }
    }

    let session_id = service.session_id.expect("session was just established");
    for object in &mut service.objects {
        match bus
            .proxy_object(&service.announcement.sender, &object.path)
            .with_session_id(session_id)
            .introspect()
            .await
        {
            Ok(xml) => match parse_introspection(&xml) {
                Ok(introspection) => {
                    object.introspection = Some(introspection);
                    println!("Introspection at {}:", object.path);
                    let mut entries = 0;
                    if let Some(introspection) = &object.introspection {
                        for interface in &introspection.interfaces {
                            println!("  Interface {}", interface.name);
                            for method in &interface.methods {
                                entries += 1;
                                println!(
                                    "    Method {}({}) -> {}",
                                    method.name,
                                    method.input_signature(),
                                    method.output_signature()
                                );
                            }
                            for signal in &interface.signals {
                                entries += 1;
                                println!("    Signal {}({})", signal.name, signal.signature());
                            }
                            for property in &interface.properties {
                                entries += 1;
                                println!(
                                    "    Property {}: {} ({:?})",
                                    property.name, property.signature, property.access
                                );
                            }
                        }
                    }
                    if entries == 0 {
                        println!("    (no methods, signals, or properties found)");
                    }
                }
                Err(error) => {
                    eprintln!("Could not parse introspection at {}: {error}", object.path)
                }
            },
            Err(error) => eprintln!("Introspection failed at {}: {error}", object.path),
        }
    }
}

fn register_announcement(
    announcement: AboutAnnouncement,
    owner_names: &HashMap<String, HashSet<String>>,
    services: &mut Vec<Service>,
) {
    let advertised_names = owner_names
        .get(&announcement.sender)
        .cloned()
        .unwrap_or_default();
    register_service(announcement, &advertised_names, services);
}

fn register_service(
    announcement: AboutAnnouncement,
    advertised_names: &HashSet<String>,
    services: &mut Vec<Service>,
) {
    if let Some(service) = services
        .iter_mut()
        .find(|service| service.announcement.sender == announcement.sender)
    {
        service
            .advertised_names
            .extend(advertised_names.iter().cloned());
        return;
    }
    println!(
        "\nDiscovered {} (session port {}).",
        announcement.sender, announcement.session_port
    );
    services.push(Service {
        objects: announcement
            .objects
            .iter()
            .map(|object| RemoteObject {
                path: object.path.clone(),
                introspection: None,
            })
            .collect(),
        announcement,
        advertised_names: advertised_names.clone(),
        session_id: None,
    });
}

fn remove_lost_advertisement(
    name: &str,
    name_owners: &mut HashMap<String, String>,
    owner_names: &mut HashMap<String, HashSet<String>>,
    services: &mut Vec<Service>,
) -> Option<String> {
    let owner = name_owners.remove(name)?;
    for service in services
        .iter_mut()
        .filter(|service| service.announcement.sender == owner)
    {
        service.advertised_names.remove(name);
    }

    let owner_still_advertises = owner_names.get_mut(&owner).is_some_and(|names| {
        names.remove(name);
        !names.is_empty()
    });
    if owner_still_advertises {
        return None;
    }

    forget_owner(&owner, name_owners, owner_names, services).then_some(owner)
}

fn forget_owner(
    owner: &str,
    name_owners: &mut HashMap<String, String>,
    owner_names: &mut HashMap<String, HashSet<String>>,
    services: &mut Vec<Service>,
) -> bool {
    name_owners.retain(|_, name_owner| name_owner != owner);
    owner_names.remove(owner);
    let initial_len = services.len();
    services.retain(|service| service.announcement.sender != owner);
    services.len() != initial_len
}

fn remember_unresolved_advertisement(name: &str, unresolved: &mut HashSet<String>) {
    if !is_internal_advertised_name(name) {
        unresolved.insert(name.to_owned());
    }
}

fn is_internal_advertised_name(name: &str) -> bool {
    name.starts_with("org.alljoyn.About.")
        || name.starts_with("org.alljoyn.BusNode.")
        || name.starts_with("org.alljoyn.sl.")
}

async fn handle_lost_advertisement(
    bus: &BusAttachment,
    name: &str,
    name_owners: &mut HashMap<String, String>,
    owner_names: &mut HashMap<String, HashSet<String>>,
    services: &mut Vec<Service>,
    unresolved_advertisements: &mut HashSet<String>,
    monitors: &mut Vec<SignalMonitor>,
) {
    println!("\nLost advertised name {name}.");
    let was_unresolved = unresolved_advertisements.remove(name);
    if let Some(owner) = remove_lost_advertisement(name, name_owners, owner_names, services) {
        remove_monitors_for_owner(bus, &owner, monitors).await;
        println!("\nService {owner} stopped advertising and was removed from the list.");
        return;
    }

    // When a service lives on another routing node, the local router may not
    // know the owner of its advertised name. In that case, fall back to
    // checking whether any known service is still reachable.
    if was_unresolved {
        remove_unreachable_services(bus, services, name_owners, owner_names).await;
    }
}

fn remote_error_means_missing_service(error: &RemoteError) -> bool {
    match error.kind {
        RemoteErrorKind::Standard(
            StandardErrorKind::NameHasNoOwner | StandardErrorKind::ServiceUnknown,
        ) => true,
        // The router uses org.alljoyn.Bus.Blocked for method calls that cannot
        // be routed. Only the "destination does not exist" variant means the
        // service is gone; other Blocked errors may be policy decisions.
        RemoteErrorKind::AllJoyn(_) => {
            error.error_name == "org.alljoyn.Bus.Blocked"
                && error
                    .message
                    .as_deref()
                    .is_some_and(|message| message.contains("destination does not exist"))
        }
        _ => false,
    }
}

async fn service_is_active(bus: &BusAttachment, service: &Service) -> Result<bool, BusError> {
    let mut resolved_name_owner = false;
    for advertised_name in &service.advertised_names {
        match get_name_owner(bus, advertised_name).await {
            Ok(owner) if owner == service.announcement.sender => return Ok(true),
            Ok(_) => resolved_name_owner = true,
            Err(BusError::RemoteError(_) | BusError::Timeout) => {}
            Err(error) => return Err(error),
        }
    }
    if resolved_name_owner {
        return Ok(false);
    }

    let proxy = bus.proxy_object(&service.announcement.sender, "/");
    let ping = proxy.call_method_with_timeout(
        "org.freedesktop.DBus.Peer",
        "Ping",
        "",
        &[],
        SERVICE_CHECK_TIMEOUT,
    );
    match ping.await {
        Ok(values) if values.is_empty() => Ok(true),
        Ok(_) => Err(BusError::InvalidRouterReply(
            "Peer.Ping returned an unexpected reply",
        )),
        Err(BusError::RemoteError(error)) if remote_error_means_missing_service(&error) => {
            Ok(false)
        }
        Err(BusError::Timeout) => Ok(false),
        Err(BusError::RemoteError(_)) => Ok(true),
        Err(error) => Err(error),
    }
}

async fn get_name_owner(bus: &BusAttachment, name: &str) -> Result<String, BusError> {
    let values = bus
        .proxy_object("org.freedesktop.DBus", "/org/freedesktop/DBus")
        .call_method_with_timeout(
            "org.freedesktop.DBus",
            "GetNameOwner",
            "s",
            &[Value::String(name.to_owned())],
            SERVICE_CHECK_TIMEOUT,
        )
        .await?;
    let [Value::String(owner)] = values.as_slice() else {
        return Err(BusError::InvalidRouterReply(
            "GetNameOwner returned an unexpected reply",
        ));
    };
    Ok(owner.clone())
}

async fn call_command(bus: &BusAttachment, line: &str, services: &[Service]) -> Result<(), String> {
    let mut cursor = 0;
    let _command = take_token(line, &mut cursor).ok_or_else(|| "expected 'call'".to_owned())?;
    let service_index = take_token(line, &mut cursor)
        .ok_or_else(|| "missing service number".to_owned())?
        .parse::<usize>()
        .map_err(|_| "service number must be an integer".to_owned())?;
    let path = take_token(line, &mut cursor).ok_or_else(|| "missing object path".to_owned())?;
    let full_method = take_token(line, &mut cursor)
        .ok_or_else(|| "missing method; expected <interface.method>".to_owned())?;
    let json_arguments = line[cursor..].trim();

    let service = services
        .get(
            service_index
                .checked_sub(1)
                .ok_or_else(|| "service numbers start at 1".to_owned())?,
        )
        .ok_or_else(|| format!("no service numbered {service_index}"))?;
    let session_id = service
        .session_id
        .ok_or_else(|| "inspect this service first to join its session".to_owned())?;
    let object = service
        .objects
        .iter()
        .find(|object| object.path == path)
        .ok_or_else(|| format!("service does not announce object path {path}"))?;
    let (interface, method_name) = full_method
        .rsplit_once('.')
        .ok_or_else(|| "method must be written as <interface.method>".to_owned())?;
    let introspection = object
        .introspection
        .as_ref()
        .ok_or_else(|| "inspect this service first to load its introspection".to_owned())?;
    let method = introspection
        .interfaces
        .iter()
        .find(|candidate| candidate.name == interface)
        .and_then(|interface| {
            interface
                .methods
                .iter()
                .find(|method| method.name == method_name)
        })
        .ok_or_else(|| format!("method {full_method} was not found; inspect the service first"))?;
    let input_signature = method.input_signature();
    let input_types = method_signature_types(method, ArgumentDirection::In)?;
    let output_types = method_signature_types(method, ArgumentDirection::Out)?;

    let json_arguments = if json_arguments.is_empty() {
        JsonValue::Array(Vec::new())
    } else {
        serde_json::from_str(json_arguments)
            .map_err(|error| format!("invalid JSON argument array: {error}"))?
    };
    let JsonValue::Array(arguments) = json_arguments else {
        return Err("method arguments must be a JSON array".to_owned());
    };
    if arguments.len() != input_types.len() {
        return Err(format!(
            "method expects {} arguments, received {}",
            input_types.len(),
            arguments.len()
        ));
    }
    let values = input_types
        .iter()
        .zip(&arguments)
        .map(|(ty, argument)| json_to_value(ty, argument))
        .collect::<Result<Vec<_>, _>>()?;
    let reply = bus
        .proxy_object(&service.announcement.sender, path)
        .with_session_id(session_id)
        .call_method(interface, method_name, &input_signature, &values)
        .await
        .map_err(|error| error.to_string())?;
    if reply.len() != output_types.len() {
        return Err(format!(
            "method signature declares {} outputs but router returned {}",
            output_types.len(),
            reply.len()
        ));
    }
    let output = reply
        .iter()
        .map(value_to_json)
        .collect::<Result<Vec<_>, _>>()?;
    println!(
        "{}",
        serde_json::to_string_pretty(&JsonValue::Array(output)).unwrap()
    );
    Ok(())
}

fn method_signature_types(
    method: &Method,
    direction: ArgumentDirection,
) -> Result<Vec<SignatureType>, String> {
    method
        .arguments
        .iter()
        .filter(|argument| argument.direction == direction)
        .map(|argument| {
            let mut types = parse_signature(argument.signature.as_str())
                .map_err(|error| format!("invalid introspection type: {error}"))?;
            if types.len() != 1 {
                return Err(format!(
                    "argument type {:?} must contain exactly one type",
                    argument.signature.as_str()
                ));
            }
            Ok(types.remove(0))
        })
        .collect()
}

fn take_token<'a>(input: &'a str, cursor: &mut usize) -> Option<&'a str> {
    let remaining = &input[*cursor..];
    let start = remaining.find(|character: char| !character.is_whitespace())?;
    let token_start = *cursor + start;
    let token_end = input[token_start..]
        .find(char::is_whitespace)
        .map(|offset| token_start + offset)
        .unwrap_or(input.len());
    *cursor = token_end;
    Some(&input[token_start..token_end])
}

fn json_to_value(ty: &SignatureType, json: &JsonValue) -> Result<Value, String> {
    match ty {
        SignatureType::Byte => json
            .as_u64()
            .and_then(|value| u8::try_from(value).ok())
            .map(Value::Byte)
            .ok_or_else(|| "expected an unsigned 8-bit integer".to_owned()),
        SignatureType::Boolean => json
            .as_bool()
            .map(Value::Boolean)
            .ok_or_else(|| "expected a boolean".to_owned()),
        SignatureType::Int16 => json
            .as_i64()
            .and_then(|value| i16::try_from(value).ok())
            .map(Value::Int16)
            .ok_or_else(|| "expected a signed 16-bit integer".to_owned()),
        SignatureType::UInt16 => json
            .as_u64()
            .and_then(|value| u16::try_from(value).ok())
            .map(Value::UInt16)
            .ok_or_else(|| "expected an unsigned 16-bit integer".to_owned()),
        SignatureType::Int32 => json
            .as_i64()
            .and_then(|value| i32::try_from(value).ok())
            .map(Value::Int32)
            .ok_or_else(|| "expected a signed 32-bit integer".to_owned()),
        SignatureType::UInt32 => json
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .map(Value::UInt32)
            .ok_or_else(|| "expected an unsigned 32-bit integer".to_owned()),
        SignatureType::Int64 => json
            .as_i64()
            .map(Value::Int64)
            .ok_or_else(|| "expected a signed 64-bit integer".to_owned()),
        SignatureType::UInt64 => json
            .as_u64()
            .map(Value::UInt64)
            .ok_or_else(|| "expected an unsigned 64-bit integer".to_owned()),
        SignatureType::Double => json
            .as_f64()
            .map(Value::Double)
            .ok_or_else(|| "expected a number".to_owned()),
        SignatureType::String => json
            .as_str()
            .map(|value| Value::String(value.to_owned()))
            .ok_or_else(|| "expected a string".to_owned()),
        SignatureType::ObjectPath => json
            .as_str()
            .map(|value| Value::ObjectPath(value.to_owned()))
            .ok_or_else(|| "expected an object-path string".to_owned()),
        SignatureType::Signature => json
            .as_str()
            .map(|value| Value::Signature(value.to_owned()))
            .ok_or_else(|| "expected a signature string".to_owned()),
        SignatureType::Handle => json
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .map(Value::Handle)
            .ok_or_else(|| "expected an unsigned 32-bit handle".to_owned()),
        SignatureType::Array(element_type) => {
            if let SignatureType::DictEntry(key_type, value_type) = element_type.as_ref() {
                json_to_dictionary(key_type, value_type, json)
            } else {
                let JsonValue::Array(values) = json else {
                    return Err("expected a JSON array".to_owned());
                };
                Ok(Value::Array {
                    element_type: element_type.as_ref().clone(),
                    values: values
                        .iter()
                        .map(|value| json_to_value(element_type, value))
                        .collect::<Result<Vec<_>, _>>()?,
                })
            }
        }
        SignatureType::Struct(fields) => {
            let JsonValue::Array(values) = json else {
                return Err("expected a JSON array for the struct".to_owned());
            };
            if fields.len() != values.len() {
                return Err(format!(
                    "struct expects {} fields, received {}",
                    fields.len(),
                    values.len()
                ));
            }
            Ok(Value::Struct(
                fields
                    .iter()
                    .zip(values)
                    .map(|(field, value)| json_to_value(field, value))
                    .collect::<Result<Vec<_>, _>>()?,
            ))
        }
        SignatureType::DictEntry(_, _) => {
            Err("dictionary entries are represented by JSON objects or key/value pairs".to_owned())
        }
        SignatureType::Variant => json_to_variant(json),
    }
}

fn json_to_dictionary(
    key_type: &SignatureType,
    value_type: &SignatureType,
    json: &JsonValue,
) -> Result<Value, String> {
    let mut entries = Vec::new();
    match json {
        JsonValue::Object(values) if *key_type == SignatureType::String => {
            for (key, value) in values {
                entries.push(Value::DictEntry(
                    Box::new(json_to_value(key_type, &JsonValue::String(key.clone()))?),
                    Box::new(json_to_value(value_type, value)?),
                ));
            }
        }
        JsonValue::Array(values) => {
            for entry in values {
                let JsonValue::Array(pair) = entry else {
                    return Err("dictionary entries must be two-element JSON arrays".to_owned());
                };
                if pair.len() != 2 {
                    return Err("dictionary entries must contain a key and value".to_owned());
                }
                entries.push(Value::DictEntry(
                    Box::new(json_to_value(key_type, &pair[0])?),
                    Box::new(json_to_value(value_type, &pair[1])?),
                ));
            }
        }
        _ => return Err("expected a JSON object or array of key/value pairs".to_owned()),
    }
    Ok(Value::Array {
        element_type: SignatureType::DictEntry(
            Box::new(key_type.clone()),
            Box::new(value_type.clone()),
        ),
        values: entries,
    })
}

fn json_to_variant(json: &JsonValue) -> Result<Value, String> {
    if let JsonValue::Object(fields) = json {
        if let (Some(JsonValue::String(signature)), Some(value)) =
            (fields.get("$type"), fields.get("$value"))
        {
            let mut types = parse_signature(signature).map_err(|error| error.to_string())?;
            if types.len() != 1 {
                return Err("variant $type must contain exactly one complete signature".to_owned());
            }
            let signature = types.remove(0);
            let value = json_to_value(&signature, value)?;
            return Ok(Value::Variant {
                signature,
                value: Box::new(value),
            });
        }
    }
    let (signature, value) = infer_variant_value(json)?;
    Ok(Value::Variant {
        signature,
        value: Box::new(value),
    })
}

fn infer_variant_value(json: &JsonValue) -> Result<(SignatureType, Value), String> {
    match json {
        JsonValue::Null => Err("null has no AllJoyn value type".to_owned()),
        JsonValue::Bool(value) => Ok((SignatureType::Boolean, Value::Boolean(*value))),
        JsonValue::Number(number) => infer_number(number),
        JsonValue::String(value) => Ok((SignatureType::String, Value::String(value.to_owned()))),
        JsonValue::Array(values) => {
            if values.is_empty() {
                return Err(
                    "empty arrays in variants need an explicit {\"$type\":\"as\",\"$value\":[]} type tag"
                        .to_owned(),
                );
            }
            let inferred = values
                .iter()
                .map(infer_variant_value)
                .collect::<Result<Vec<_>, _>>()?;
            let homogeneous_type = inferred
                .first()
                .map(|(ty, _)| ty.clone())
                .expect("non-empty array");
            if inferred.iter().all(|(ty, _)| *ty == homogeneous_type) {
                Ok((
                    SignatureType::Array(Box::new(homogeneous_type)),
                    Value::Array {
                        element_type: inferred[0].0.clone(),
                        values: inferred.into_iter().map(|(_, value)| value).collect(),
                    },
                ))
            } else {
                Ok((
                    SignatureType::Array(Box::new(SignatureType::Variant)),
                    Value::Array {
                        element_type: SignatureType::Variant,
                        values: inferred
                            .into_iter()
                            .map(|(signature, value)| Value::Variant {
                                signature,
                                value: Box::new(value),
                            })
                            .collect(),
                    },
                ))
            }
        }
        JsonValue::Object(values) => {
            let key_type = SignatureType::String;
            let value_type = SignatureType::Variant;
            let entries = values
                .iter()
                .map(|(key, value)| {
                    let (signature, value) = infer_variant_value(value)?;
                    Ok(Value::DictEntry(
                        Box::new(Value::String(key.clone())),
                        Box::new(Value::Variant {
                            signature,
                            value: Box::new(value),
                        }),
                    ))
                })
                .collect::<Result<Vec<_>, String>>()?;
            Ok((
                SignatureType::Array(Box::new(SignatureType::DictEntry(
                    Box::new(key_type),
                    Box::new(value_type),
                ))),
                Value::Array {
                    element_type: SignatureType::DictEntry(
                        Box::new(SignatureType::String),
                        Box::new(SignatureType::Variant),
                    ),
                    values: entries,
                },
            ))
        }
    }
}

fn infer_number(number: &Number) -> Result<(SignatureType, Value), String> {
    if let Some(value) = number.as_u64() {
        if let Ok(value) = u32::try_from(value) {
            return Ok((SignatureType::UInt32, Value::UInt32(value)));
        }
        return Ok((SignatureType::UInt64, Value::UInt64(value)));
    }
    if let Some(value) = number.as_i64() {
        if let Ok(value) = i32::try_from(value) {
            return Ok((SignatureType::Int32, Value::Int32(value)));
        }
        return Ok((SignatureType::Int64, Value::Int64(value)));
    }
    number
        .as_f64()
        .map(|value| (SignatureType::Double, Value::Double(value)))
        .ok_or_else(|| "cannot infer an AllJoyn numeric type".to_owned())
}

fn value_to_json(value: &Value) -> Result<JsonValue, String> {
    match value {
        Value::Byte(value) => Ok(json!(value)),
        Value::Boolean(value) => Ok(json!(value)),
        Value::Int16(value) => Ok(json!(value)),
        Value::UInt16(value) => Ok(json!(value)),
        Value::Int32(value) => Ok(json!(value)),
        Value::UInt32(value) => Ok(json!(value)),
        Value::Int64(value) => Ok(json!(value)),
        Value::UInt64(value) => Ok(json!(value)),
        Value::Double(value) => Number::from_f64(*value)
            .map(JsonValue::Number)
            .ok_or_else(|| "cannot serialize a non-finite floating-point value".to_owned()),
        Value::String(value) | Value::ObjectPath(value) | Value::Signature(value) => {
            Ok(json!(value))
        }
        Value::Handle(value) => Ok(json!(value)),
        Value::Array {
            element_type: SignatureType::DictEntry(_, _),
            values,
        } => dictionary_to_json(values),
        Value::Array { values, .. } | Value::Struct(values) => values
            .iter()
            .map(value_to_json)
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array),
        Value::DictEntry(key, value) => Ok(JsonValue::Array(vec![
            value_to_json(key)?,
            value_to_json(value)?,
        ])),
        Value::Variant { signature, value } => Ok(json!({
            "$type": signature_to_string(signature),
            "$value": value_to_json(value)?,
        })),
    }
}

fn dictionary_to_json(entries: &[Value]) -> Result<JsonValue, String> {
    let is_string_keyed = entries.iter().all(|entry| {
        matches!(
            entry,
            Value::DictEntry(key, _) if matches!(key.as_ref(), Value::String(_))
        )
    });
    if is_string_keyed {
        let mut object = Map::new();
        for entry in entries {
            let Value::DictEntry(key, value) = entry else {
                return Err("invalid dictionary entry".to_owned());
            };
            let Value::String(key) = key.as_ref() else {
                return Err("dictionary key changed type".to_owned());
            };
            object.insert(key.clone(), value_to_json(value)?);
        }
        Ok(JsonValue::Object(object))
    } else {
        entries
            .iter()
            .map(value_to_json)
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array)
    }
}

fn signature_to_string(signature: &SignatureType) -> String {
    match signature {
        SignatureType::Byte => "y".to_owned(),
        SignatureType::Boolean => "b".to_owned(),
        SignatureType::Int16 => "n".to_owned(),
        SignatureType::UInt16 => "q".to_owned(),
        SignatureType::Int32 => "i".to_owned(),
        SignatureType::UInt32 => "u".to_owned(),
        SignatureType::Int64 => "x".to_owned(),
        SignatureType::UInt64 => "t".to_owned(),
        SignatureType::Double => "d".to_owned(),
        SignatureType::String => "s".to_owned(),
        SignatureType::ObjectPath => "o".to_owned(),
        SignatureType::Signature => "g".to_owned(),
        SignatureType::Handle => "h".to_owned(),
        SignatureType::Variant => "v".to_owned(),
        SignatureType::Array(element) => format!("a{}", signature_to_string(element)),
        SignatureType::Struct(fields) => format!(
            "({})",
            fields.iter().map(signature_to_string).collect::<String>()
        ),
        SignatureType::DictEntry(key, value) => {
            format!(
                "{{{}{}}}",
                signature_to_string(key),
                signature_to_string(value)
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn service(sender: &str, advertised_names: &[&str]) -> Service {
        Service {
            announcement: AboutAnnouncement {
                sender: sender.to_owned(),
                version: 1,
                session_port: 42,
                objects: Vec::new(),
            },
            advertised_names: advertised_names
                .iter()
                .map(|name| (*name).to_owned())
                .collect(),
            session_id: None,
            objects: Vec::new(),
        }
    }

    fn method_return_for(request: &Message, signature: &str, values: &[Value]) -> Message {
        Message {
            endian: alljoyn::Endian::Little,
            message_type: MessageType::MethodReturn,
            flags: 0,
            version: 1,
            serial: request.serial + 100,
            fields: vec![
                HeaderField::ReplySerial(request.serial),
                HeaderField::Signature(signature.to_owned()),
            ],
            body: alljoyn::encode_body(alljoyn::Endian::Little, signature, values).unwrap(),
        }
    }

    fn error_reply_for(request: &Message, error_name: &str, description: &str) -> Message {
        Message {
            endian: alljoyn::Endian::Little,
            message_type: MessageType::Error,
            flags: 0,
            version: 1,
            serial: request.serial + 100,
            fields: vec![
                HeaderField::ReplySerial(request.serial),
                HeaderField::ErrorName(error_name.to_owned()),
                HeaderField::Signature("s".to_owned()),
            ],
            body: alljoyn::encode_body(
                alljoyn::Endian::Little,
                "s",
                &[Value::String(description.to_owned())],
            )
            .unwrap(),
        }
    }

    #[test]
    fn signal_monitor_rules_are_scoped_and_reject_match_rule_injection() {
        assert_eq!(
            signal_match_rule(":device.1", "org.example.Control").unwrap(),
            "type='signal',interface='org.example.Control',sender=':device.1'"
        );
        assert!(signal_match_rule(":device.1", "org.example.Control',member='Ping").is_err());
        assert!(signal_match_rule(
            ":device.1',interface='org.example.Other",
            "org.example.Control"
        )
        .is_err());
    }

    #[test]
    fn signal_monitors_filter_by_service_and_interface() {
        let monitor = SignalMonitor {
            sender: ":device.1".to_owned(),
            interface: "org.example.Control".to_owned(),
            match_rule: String::new(),
        };
        let signal = Message {
            endian: alljoyn::Endian::Little,
            message_type: MessageType::Signal,
            flags: 0,
            version: 1,
            serial: 1,
            fields: vec![
                HeaderField::Path("/org/example/Control".to_owned()),
                HeaderField::Interface("org.example.Control".to_owned()),
                HeaderField::Member("Changed".to_owned()),
                HeaderField::Sender(":device.1".to_owned()),
                HeaderField::Signature("u".to_owned()),
            ],
            body: alljoyn::encode_body(alljoyn::Endian::Little, "u", &[Value::UInt32(7)]).unwrap(),
        };
        assert!(signal_matches_monitor(&monitor, &signal));

        let wrong_interface = Message {
            fields: vec![
                HeaderField::Path("/org/example/Control".to_owned()),
                HeaderField::Interface("org.example.Other".to_owned()),
                HeaderField::Member("Changed".to_owned()),
                HeaderField::Sender(":device.1".to_owned()),
                HeaderField::Signature("u".to_owned()),
            ],
            ..signal.clone()
        };
        assert!(!signal_matches_monitor(&monitor, &wrong_interface));

        let wrong_sender = Message {
            fields: vec![
                HeaderField::Path("/org/example/Control".to_owned()),
                HeaderField::Interface("org.example.Control".to_owned()),
                HeaderField::Member("Changed".to_owned()),
                HeaderField::Sender(":device.2".to_owned()),
                HeaderField::Signature("u".to_owned()),
            ],
            ..signal
        };
        assert!(!signal_matches_monitor(&monitor, &wrong_sender));
    }

    #[tokio::test]
    async fn monitor_registers_interface_match_and_joins_the_service() {
        let (client, mut server) = tokio::io::duplex(4096);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let ping = alljoyn::read_message(&mut server).await.unwrap();
            assert_eq!(
                ping.field(2),
                Some(&HeaderField::Interface(
                    "org.freedesktop.DBus.Peer".to_owned()
                ))
            );
            server
                .write_all(&method_return_for(&ping, "", &[]).encode().unwrap())
                .await
                .unwrap();

            let add_match = alljoyn::read_message(&mut server).await.unwrap();
            assert_eq!(
                add_match.field(3),
                Some(&HeaderField::Member("AddMatch".to_owned()))
            );
            assert_eq!(
                add_match.decode_body().unwrap(),
                [Value::String(
                    "type='signal',interface='org.example.Control',sender=':device.1'".to_owned()
                )]
            );
            server
                .write_all(&method_return_for(&add_match, "", &[]).encode().unwrap())
                .await
                .unwrap();

            let join = alljoyn::read_message(&mut server).await.unwrap();
            assert_eq!(
                join.field(3),
                Some(&HeaderField::Member("JoinSession".to_owned()))
            );
            let join_reply = method_return_for(
                &join,
                "uua{sv}",
                &[
                    Value::UInt32(1),
                    Value::UInt32(77),
                    Value::Array {
                        element_type: SignatureType::DictEntry(
                            Box::new(SignatureType::String),
                            Box::new(SignatureType::Variant),
                        ),
                        values: Vec::new(),
                    },
                ],
            );
            server
                .write_all(&join_reply.encode().unwrap())
                .await
                .unwrap();

            let remove_match = alljoyn::read_message(&mut server).await.unwrap();
            assert_eq!(
                remove_match.field(3),
                Some(&HeaderField::Member("RemoveMatch".to_owned()))
            );
            server
                .write_all(&method_return_for(&remove_match, "", &[]).encode().unwrap())
                .await
                .unwrap();
        });

        let mut service = service(":device.1", &[]);
        service.announcement.objects = vec![alljoyn::AboutObjectDescription {
            path: "/org/example/Control".to_owned(),
            interfaces: vec!["org.example.Control".to_owned()],
        }];
        let mut monitors = Vec::new();
        start_monitor(&bus, &mut service, 1, "org.example.Control", &mut monitors)
            .await
            .unwrap();
        assert_eq!(service.session_id, Some(77));
        assert_eq!(monitors.len(), 1);
        stop_monitor(&bus, ":device.1", "org.example.Control", &mut monitors).await;
        assert!(monitors.is_empty());

        server_task.await.unwrap();
        bus.disconnect().await;
    }

    #[test]
    fn registers_about_announcement_without_resolved_bus_name() {
        let announcement = AboutAnnouncement {
            sender: ":device.1".to_owned(),
            version: 1,
            session_port: 42,
            objects: Vec::new(),
        };
        let mut services = Vec::new();

        register_announcement(announcement, &HashMap::new(), &mut services);

        assert_eq!(services.len(), 1);
        assert_eq!(services[0].announcement.sender, ":device.1");
        assert_eq!(services[0].announcement.session_port, 42);
        assert!(services[0].advertised_names.is_empty());
    }

    #[test]
    fn tracks_unresolved_user_advertisements_but_not_internal_names() {
        let mut unresolved = HashSet::new();

        remember_unresolved_advertisement("org.example.Remote", &mut unresolved);
        remember_unresolved_advertisement("org.alljoyn.sl.device.1", &mut unresolved);
        remember_unresolved_advertisement("org.alljoyn.About.sl.device.1", &mut unresolved);
        remember_unresolved_advertisement("org.alljoyn.BusNode.device1", &mut unresolved);

        assert_eq!(unresolved, HashSet::from(["org.example.Remote".to_owned()]));
    }

    #[test]
    fn treats_unroutable_blocked_errors_as_missing_services() {
        let missing = RemoteError {
            error_name: "org.alljoyn.Bus.Blocked".to_owned(),
            message: Some(
                "Remote method call blocked -- destination does not exist.  Destination = :remote.1"
                    .to_owned(),
            ),
            body_decode_error: None,
            kind: RemoteErrorKind::AllJoyn(alljoyn::AllJoynErrorKind::BusStatus),
        };
        let policy = RemoteError {
            error_name: "org.alljoyn.Bus.Blocked".to_owned(),
            message: Some(
                "Remote method call blocked -- policy rule denies message delivery.".to_owned(),
            ),
            body_decode_error: None,
            kind: RemoteErrorKind::AllJoyn(alljoyn::AllJoynErrorKind::BusStatus),
        };

        assert!(remote_error_means_missing_service(&missing));
        assert!(!remote_error_means_missing_service(&policy));
    }

    #[test]
    fn removes_a_service_only_after_its_last_advertised_name_is_lost() {
        let sender = ":device.1";
        let first = "org.example.First";
        let second = "org.example.Second";
        let mut services = vec![service(sender, &[first, second])];
        let mut name_owners = HashMap::from([
            (first.to_owned(), sender.to_owned()),
            (second.to_owned(), sender.to_owned()),
        ]);
        let mut owner_names = HashMap::from([(
            sender.to_owned(),
            HashSet::from([first.to_owned(), second.to_owned()]),
        )]);

        assert_eq!(
            remove_lost_advertisement(first, &mut name_owners, &mut owner_names, &mut services),
            None
        );
        assert_eq!(services.len(), 1);
        assert_eq!(
            services[0].advertised_names,
            HashSet::from([second.to_owned()])
        );

        assert_eq!(
            remove_lost_advertisement(second, &mut name_owners, &mut owner_names, &mut services),
            Some(sender.to_owned())
        );
        assert!(services.is_empty());
        assert!(owner_names.is_empty());
    }

    #[tokio::test]
    async fn detects_disappeared_services_with_peer_ping() {
        let (client, mut server) = tokio::io::duplex(4096);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let request = alljoyn::read_message(&mut server).await.unwrap();
            assert_eq!(
                request.field(2),
                Some(&alljoyn::HeaderField::Interface(
                    "org.freedesktop.DBus.Peer".to_owned()
                ))
            );
            assert_eq!(
                request.field(3),
                Some(&alljoyn::HeaderField::Member("Ping".to_owned()))
            );
            let reply = alljoyn::Message {
                endian: alljoyn::Endian::Little,
                message_type: alljoyn::MessageType::Error,
                flags: 0,
                version: 1,
                serial: request.serial + 1,
                fields: vec![
                    alljoyn::HeaderField::ErrorName(
                        "org.freedesktop.DBus.Error.NameHasNoOwner".to_owned(),
                    ),
                    alljoyn::HeaderField::ReplySerial(request.serial),
                    alljoyn::HeaderField::Signature("s".to_owned()),
                ],
                body: alljoyn::encode_body(
                    alljoyn::Endian::Little,
                    "s",
                    &[Value::String("name no longer exists".to_owned())],
                )
                .unwrap(),
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let mut services = vec![service(":gone.1", &[])];
        list_services(
            &bus,
            &mut services,
            &mut HashMap::new(),
            &mut HashMap::new(),
        )
        .await;
        assert!(services.is_empty());
        server_task.await.unwrap();
        bus.disconnect().await;
    }

    #[tokio::test]
    async fn detects_remote_services_that_return_alljoyn_blocked() {
        let (client, mut server) = tokio::io::duplex(4096);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let request = alljoyn::read_message(&mut server).await.unwrap();
            assert_eq!(
                request.field(6),
                Some(&alljoyn::HeaderField::Destination(":gone.1".to_owned()))
            );
            let reply = error_reply_for(
                &request,
                "org.alljoyn.Bus.Blocked",
                "Remote method call blocked -- destination does not exist.  Destination = :gone.1",
            );
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let mut services = vec![service(":gone.1", &[])];
        list_services(
            &bus,
            &mut services,
            &mut HashMap::new(),
            &mut HashMap::new(),
        )
        .await;
        assert!(services.is_empty());
        server_task.await.unwrap();
        bus.disconnect().await;
    }

    #[tokio::test]
    async fn keeps_remote_services_blocked_by_policy() {
        let (client, mut server) = tokio::io::duplex(4096);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let request = alljoyn::read_message(&mut server).await.unwrap();
            let reply = error_reply_for(
                &request,
                "org.alljoyn.Bus.Blocked",
                "Remote method call blocked -- policy rule denies message delivery.  Destination = :remote.1",
            );
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let mut services = vec![service(":remote.1", &[])];
        list_services(
            &bus,
            &mut services,
            &mut HashMap::new(),
            &mut HashMap::new(),
        )
        .await;
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].announcement.sender, ":remote.1");
        server_task.await.unwrap();
        bus.disconnect().await;
    }

    #[tokio::test]
    async fn lost_unresolved_advertisement_removes_unreachable_service() {
        let (client, mut server) = tokio::io::duplex(4096);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let request = alljoyn::read_message(&mut server).await.unwrap();
            let reply = error_reply_for(
                &request,
                "org.alljoyn.Bus.Blocked",
                "Remote method call blocked -- destination does not exist.  Destination = :remote.1",
            );
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let mut services = vec![service(":remote.1", &[])];
        let mut name_owners = HashMap::new();
        let mut owner_names = HashMap::new();
        let mut unresolved_advertisements = HashSet::from(["org.example.Remote".to_owned()]);
        let mut monitors = Vec::new();
        handle_lost_advertisement(
            &bus,
            "org.example.Remote",
            &mut name_owners,
            &mut owner_names,
            &mut services,
            &mut unresolved_advertisements,
            &mut monitors,
        )
        .await;
        assert!(services.is_empty());
        assert!(unresolved_advertisements.is_empty());
        server_task.await.unwrap();
        bus.disconnect().await;
    }

    #[test]
    fn consumes_typed_introspection_for_method_calls() {
        let node = parse_introspection(
            r#"<node><interface name="org.example.Service">
                 <method name="Echo"><arg type="s" direction="in"/><arg type="s" direction="out"/></method>
                 <method name="Set"><arg type="a{sv}"/></method>
                 <signal name="Changed"><arg type="u"/></signal>
               </interface></node>"#,
        )
        .unwrap();
        let interface = &node.interfaces[0];
        let echo = &interface.methods[0];
        assert_eq!(echo.input_signature(), "s");
        assert_eq!(echo.output_signature(), "s");
        assert_eq!(
            method_signature_types(echo, ArgumentDirection::In).unwrap(),
            [SignatureType::String]
        );
        assert_eq!(interface.methods[1].input_signature(), "a{sv}");
        assert_eq!(interface.methods[1].output_signature(), "");
        assert_eq!(interface.signals[0].signature(), "u");
    }

    #[test]
    fn converts_json_containers_and_infers_variant_values() {
        let dictionary_type = parse_signature("a{sv}").unwrap().remove(0);
        let json = json!({"name": "lamp", "enabled": true, "level": 4});
        let encoded = json_to_value(&dictionary_type, &json).unwrap();
        assert_eq!(
            value_to_json(&encoded).unwrap(),
            json!({
                "name": {"$type": "s", "$value": "lamp"},
                "enabled": {"$type": "b", "$value": true},
                "level": {"$type": "u", "$value": 4}
            })
        );
        let explicit = json_to_variant(&json!({"$type": "as", "$value": ["a", "b"]})).unwrap();
        assert!(matches!(
            explicit,
            Value::Variant {
                signature: SignatureType::Array(_),
                ..
            }
        ));

        let array_of_structs = parse_signature("a(us)").unwrap().remove(0);
        let json = json!([[3, "first"], [8, "second"]]);
        let encoded = json_to_value(&array_of_structs, &json).unwrap();
        assert_eq!(value_to_json(&encoded).unwrap(), json);

        let numeric_keys = parse_signature("a{us}").unwrap().remove(0);
        let json = json!([[1, "one"], [2, "two"]]);
        let encoded = json_to_value(&numeric_keys, &json).unwrap();
        assert_eq!(value_to_json(&encoded).unwrap(), json);
    }
}
