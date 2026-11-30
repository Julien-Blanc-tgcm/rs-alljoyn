use std::{error::Error, time::Duration};

use alljoyn::{
    alljoyn_service, alljoyn_service_impl, BusAttachment, BusError, MessageType, SessionPortEvent,
};

#[alljoyn_service(
    name = "org.example.RustMacroService",
    path = "/org/example/MacroService"
)]
struct MacroService;

#[alljoyn_service_impl]
impl MacroService {
    #[alljoyn_method(interface = "org.example.MacroService", name = "Echo")]
    async fn echo(&self, text: String) -> Result<String, String> {
        Ok(text)
    }

    #[alljoyn_method(interface = "org.example.MacroService", name = "Add")]
    async fn add(&self, left: u32, right: u32) -> Result<u32, String> {
        Ok(left + right)
    }

    #[alljoyn_signal(interface = "org.example.MacroService", name = "StatusChanged")]
    async fn status_changed(&self, bus: &BusAttachment, status: u32) -> Result<(), BusError> {
        unreachable!("the macro generates the signal body")
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9955".to_owned());
    let bus = BusAttachment::new();
    bus.connect_tcp(address.as_str()).await?;

    let service = MacroService;
    let mut registration = service.register_alljoyn(&bus).await?;
    println!(
        "Registered {} on port {}.",
        registration.name, registration.session_port
    );
    println!(
        "Object path {}. Introspection XML:\n{}",
        MacroService::__ALLJOYN_OBJECT_PATH,
        MacroService::alljoyn_introspection_xml()
    );
    println!("Press Ctrl-C to stop.");

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut interval = tokio::time::interval(Duration::from_secs(3));
    let mut status = 0u32;

    loop {
        tokio::select! {
            incoming = bus.receive() => {
                let message = incoming?;
                if message.message_type == MessageType::MethodCall
                    && !service.dispatch_alljoyn(&bus, &message).await?
                {
                    bus.reply_with_error(
                        &message,
                        "org.freedesktop.DBus.Error.UnknownObject",
                        "object path is not exported",
                    ).await?;
                }
            }
            event = registration.sessions.recv() => {
                match event? {
                    SessionPortEvent::JoinRequested(request) => {
                        registration.sessions.respond_to_join(&request, true).await?;
                    }
                    SessionPortEvent::Joined { session_id, joiner, .. } => {
                        println!("Session {session_id} joined by {joiner}.");
                    }
                    SessionPortEvent::Lost { session_id, reason, .. } => {
                        println!("Session {session_id} lost: {reason:?}.");
                    }
                }
            }
            _ = interval.tick() => {
                status = status.wrapping_add(1);
                service.status_changed(&bus, status).await?;
            }
            result = &mut ctrl_c => {
                result?;
                break;
            }
        }
    }

    registration.unregister().await?;
    bus.disconnect().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alljoyn::{encode_body, read_message, Endian, HeaderField, Message, Value};

    fn call(member: &str, signature: &str, arguments: &[Value]) -> Message {
        Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 7,
            fields: vec![
                HeaderField::Path("/org/example/MacroService".to_owned()),
                HeaderField::Interface("org.example.MacroService".to_owned()),
                HeaderField::Member(member.to_owned()),
                HeaderField::Sender(":client.1".to_owned()),
                HeaderField::Signature(signature.to_owned()),
            ],
            body: encode_body(Endian::Little, signature, arguments).unwrap(),
        }
    }

    #[test]
    fn generated_introspection_includes_method_and_signal_signatures() {
        let xml = MacroService::alljoyn_introspection_xml();
        assert!(xml.contains("<node name=\"/org/example/MacroService\">"));
        assert!(xml.contains("<method name=\"Echo\">"));
        assert!(xml.contains("<arg type=\"s\" direction=\"in\"/>"));
        assert!(xml.contains("<signal name=\"StatusChanged\">"));
    }

    #[tokio::test]
    async fn generated_dispatch_decodes_inputs_and_encodes_method_output() {
        let (client, mut server) = tokio::io::duplex(8192);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let call = call("Add", "uu", &[Value::UInt32(12), Value::UInt32(30)]);
        assert!(MacroService.dispatch_alljoyn(&bus, &call).await.unwrap());
        let reply = read_message(&mut server).await.unwrap();
        assert_eq!(reply.message_type, MessageType::MethodReturn);
        assert_eq!(
            reply.field(8),
            Some(&HeaderField::Signature("u".to_owned()))
        );
        assert_eq!(reply.decode_body().unwrap(), [Value::UInt32(42)]);
        bus.disconnect().await;
    }
}
