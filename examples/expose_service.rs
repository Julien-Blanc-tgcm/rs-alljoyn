use std::{error::Error, io, time::Duration};

use alljoyn::{
    BusAttachment, HeaderField, Message, MessageType, RequestNameReply, SessionOptions,
    SessionPortEvent, SignatureType, Value, REQUEST_NAME_DO_NOT_QUEUE,
};

const SERVICE_PATH: &str = "/org/example/Service";
const INTROSPECTION_XML: &str = r#"<node name="/org/example/Service">
  <interface name="org.freedesktop.DBus.Introspectable">
    <method name="Introspect">
      <arg type="s" direction="out"/>
    </method>
  </interface>
  <interface name="org.example.Service">
    <method name="Echo">
      <arg type="s" direction="in"/>
      <arg type="s" direction="out"/>
    </method>
    <signal name="StatusChanged">
      <arg type="u"/>
    </signal>
  </interface>
</node>"#;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9955".to_owned());
    let bus = BusAttachment::new();
    bus.connect_tcp(address.as_str()).await?;

    let (session_port, mut sessions) = bus.bind_session_port(0, SessionOptions::default()).await?;
    let service_name = format!("org.example.RustService{}", bus.global_guid());
    let request = bus
        .request_name(&service_name, REQUEST_NAME_DO_NOT_QUEUE)
        .await?;
    if request != RequestNameReply::PrimaryOwner {
        bus.unbind_session_port(session_port).await?;
        bus.disconnect().await;
        return Err(io::Error::other(format!(
            "could not own service name {service_name}: {request:?}"
        ))
        .into());
    }

    if let Err(error) = advertise_name(&bus, &service_name).await {
        let _ = bus.release_name(&service_name).await;
        let _ = bus.unbind_session_port(session_port).await;
        bus.disconnect().await;
        return Err(error);
    }
    if let Err(error) = announce_about(&bus, session_port).await {
        let _ = cancel_advertise_name(&bus, &service_name).await;
        let _ = bus.release_name(&service_name).await;
        let _ = bus.unbind_session_port(session_port).await;
        bus.disconnect().await;
        return Err(error);
    }

    println!("Service {service_name} is available on {address}, session port {session_port}.");
    println!("Announced {SERVICE_PATH} for About-based discovery and introspection.");
    println!("Introspectable Echo(s); StatusChanged(u) is emitted every 3 seconds.");
    println!("Press Ctrl-C to stop.");

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut interval = tokio::time::interval(Duration::from_secs(3));
    let mut status = 0u32;

    loop {
        tokio::select! {
            incoming = bus.receive() => {
                let message = incoming?;
                if message.message_type == MessageType::MethodCall {
                    handle_method_call(&bus, &message).await?;
                }
            }
            event = sessions.recv() => {
                match event? {
                    SessionPortEvent::JoinRequested(request) => {
                        println!("Accepting session {} from {}", request.session_id, request.joiner);
                        sessions.respond_to_join(&request, true).await?;
                    }
                    SessionPortEvent::Joined { session_id, joiner, .. } => {
                        println!("Session {session_id} joined by {joiner}");
                    }
                    SessionPortEvent::Lost { session_id, reason, .. } => {
                        println!("Session {session_id} lost (reason: {reason:?})");
                    }
                }
            }
            _ = interval.tick() => {
                status = status.wrapping_add(1);
                bus.emit_signal(
                    "/org/example/Service",
                    "org.example.Service",
                    "StatusChanged",
                    "u",
                    &[Value::UInt32(status)],
                    None,
                )
                .await?;
            }
            result = &mut ctrl_c => {
                result?;
                break;
            }
        }
    }

    let cancel_result = cancel_advertise_name(&bus, &service_name).await;
    let release_result = bus.release_name(&service_name).await;
    let unbind_result = bus.unbind_session_port(session_port).await;
    bus.disconnect().await;
    cancel_result?;
    release_result?;
    unbind_result?;
    Ok(())
}

async fn handle_method_call(bus: &BusAttachment, message: &Message) -> Result<(), Box<dyn Error>> {
    let path = match message.field(1) {
        Some(HeaderField::Path(path)) => path.as_str(),
        _ => {
            bus.reply_with_error(
                message,
                "org.freedesktop.DBus.Error.InvalidArgs",
                "method call has no object path",
            )
            .await?;
            return Ok(());
        }
    };
    if path != SERVICE_PATH {
        bus.reply_with_error(
            message,
            "org.freedesktop.DBus.Error.UnknownObject",
            "object path is not exported",
        )
        .await?;
        return Ok(());
    }

    let interface = match message.field(2) {
        Some(HeaderField::Interface(interface)) => interface.as_str(),
        _ => {
            bus.reply_with_error(
                message,
                "org.freedesktop.DBus.Error.InvalidArgs",
                "method call has no interface",
            )
            .await?;
            return Ok(());
        }
    };
    let member = match message.field(3) {
        Some(HeaderField::Member(member)) => member.as_str(),
        _ => {
            bus.reply_with_error(
                message,
                "org.freedesktop.DBus.Error.InvalidArgs",
                "method call has no member",
            )
            .await?;
            return Ok(());
        }
    };

    if interface == "org.freedesktop.DBus.Introspectable" && member == "Introspect" {
        if !message.decode_body()?.is_empty() {
            bus.reply_with_error(
                message,
                "org.freedesktop.DBus.Error.InvalidArgs",
                "Introspect takes no arguments",
            )
            .await?;
        } else {
            bus.reply_to_method_call(message, "s", &[Value::String(INTROSPECTION_XML.to_owned())])
                .await?;
        }
    } else if interface == "org.example.Service" && member == "Echo" {
        let arguments = message.decode_body()?;
        if let [Value::String(text)] = arguments.as_slice() {
            bus.reply_to_method_call(message, "s", &[Value::String(text.clone())])
                .await?;
        } else {
            bus.reply_with_error(
                message,
                "org.freedesktop.DBus.Error.InvalidArgs",
                "Echo expects one string argument",
            )
            .await?;
        }
    } else {
        bus.reply_with_error(
            message,
            "org.freedesktop.DBus.Error.UnknownMethod",
            "method is not implemented",
        )
        .await?;
    }
    Ok(())
}

async fn advertise_name(bus: &BusAttachment, name: &str) -> Result<(), Box<dyn Error>> {
    let reply = bus
        .proxy_object("org.alljoyn.Bus", "/org/alljoyn/Bus")
        .call_method(
            "org.alljoyn.Bus",
            "AdvertiseName",
            "sq",
            &[Value::String(name.to_owned()), Value::UInt16(u16::MAX)],
        )
        .await?;
    let [Value::UInt32(disposition)] = reply.as_slice() else {
        return Err(io::Error::other("AdvertiseName returned an unexpected signature").into());
    };
    if *disposition != 1 {
        return Err(io::Error::other(format!(
            "AdvertiseName failed with disposition {disposition}"
        ))
        .into());
    }
    Ok(())
}

async fn announce_about(bus: &BusAttachment, session_port: u16) -> Result<(), Box<dyn Error>> {
    let string_type = SignatureType::String;
    let description_type = SignatureType::Struct(vec![
        SignatureType::ObjectPath,
        SignatureType::Array(Box::new(string_type.clone())),
    ]);
    let metadata_type = SignatureType::DictEntry(
        Box::new(SignatureType::String),
        Box::new(SignatureType::Variant),
    );
    bus.emit_sessionless_signal(
        "/About",
        "org.alljoyn.About",
        "Announce",
        "qqa(oas)a{sv}",
        &[
            Value::UInt16(1),
            Value::UInt16(session_port),
            Value::Array {
                element_type: description_type,
                values: vec![Value::Struct(vec![
                    Value::ObjectPath(SERVICE_PATH.to_owned()),
                    Value::Array {
                        element_type: string_type,
                        values: vec![Value::String("org.example.Service".to_owned())],
                    },
                ])],
            },
            Value::Array {
                element_type: metadata_type,
                values: vec![
                    Value::DictEntry(
                        Box::new(Value::String("AppId".to_owned())),
                        Box::new(Value::Variant {
                            signature: SignatureType::Array(Box::new(SignatureType::Byte)),
                            value: Box::new(Value::Array {
                                element_type: SignatureType::Byte,
                                values: uuid::Uuid::new_v4()
                                    .as_bytes()
                                    .iter()
                                    .copied()
                                    .map(Value::Byte)
                                    .collect(),
                            }),
                        }),
                    ),
                    Value::DictEntry(
                        Box::new(Value::String("DefaultLanguage".to_owned())),
                        Box::new(Value::Variant {
                            signature: SignatureType::String,
                            value: Box::new(Value::String("en".to_owned())),
                        }),
                    ),
                ],
            },
        ],
    )
    .await?;
    Ok(())
}

async fn cancel_advertise_name(bus: &BusAttachment, name: &str) -> Result<(), Box<dyn Error>> {
    let reply = bus
        .proxy_object("org.alljoyn.Bus", "/org/alljoyn/Bus")
        .call_method(
            "org.alljoyn.Bus",
            "CancelAdvertiseName",
            "sq",
            &[Value::String(name.to_owned()), Value::UInt16(u16::MAX)],
        )
        .await?;
    let [Value::UInt32(disposition)] = reply.as_slice() else {
        return Err(
            io::Error::other("CancelAdvertiseName returned an unexpected signature").into(),
        );
    };
    if *disposition != 1 {
        return Err(io::Error::other(format!(
            "CancelAdvertiseName failed with disposition {disposition}"
        ))
        .into());
    }
    Ok(())
}
