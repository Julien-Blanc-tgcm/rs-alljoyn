use std::{collections::HashMap, error::Error, time::Duration};

use alljoyn::{
    alljoyn_service, alljoyn_service_impl, AllJoynValue, AllJoynVariant, BusAttachment, BusError,
    MessageType, SessionPortEvent,
};

#[derive(Debug, PartialEq, AllJoynValue)]
struct ServiceState {
    count: u32,
    label: String,
    tags: Vec<String>,
}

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

    #[alljoyn_method(interface = "org.example.MacroService", name = "EchoState")]
    async fn echo_state(&self, state: ServiceState) -> Result<ServiceState, String> {
        Ok(state)
    }

    #[alljoyn_method(
        interface = "org.example.MacroService",
        name = "EchoState2",
        out_names("returned_count", "returned_label", "returned_tags")
    )]
    async fn echo_state2(
        &self,
        #[alljoyn_arg(name = "item_count")] count: u32,
        label: String,
        tags: Vec<String>,
    ) -> Result<(u32, String, Vec<String>), String> {
        Ok((count, label, tags))
    }

    #[alljoyn_method(interface = "org.example.MacroService", name = "GetMetadata")]
    async fn get_metadata(&self) -> HashMap<String, AllJoynVariant> {
        HashMap::from([(
            "ready".to_owned(),
            AllJoynVariant::new(true).expect("bool is a supported AllJoyn value"),
        )])
    }

    #[alljoyn_method(interface = "org.example.MacroService.Diagnostics", name = "GetHealth")]
    async fn get_health(&self) -> Result<bool, String> {
        Ok(true)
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

    #[derive(Debug, PartialEq, AllJoynValue)]
    struct NestedState(ServiceState, Vec<String>);

    fn call(member: &str, signature: &str, arguments: &[Value]) -> Message {
        call_on_interface("org.example.MacroService", member, signature, arguments)
    }

    fn call_on_interface(
        interface: &str,
        member: &str,
        signature: &str,
        arguments: &[Value],
    ) -> Message {
        Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 7,
            fields: vec![
                HeaderField::Path("/org/example/MacroService".to_owned()),
                HeaderField::Interface(interface.to_owned()),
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
        assert!(xml.contains("<interface name=\"org.example.MacroService\">"));
        assert!(xml.contains(
            "<interface name=\"org.example.MacroService.Diagnostics\"><method name=\"GetHealth\">"
        ));
        assert!(xml.contains("<method name=\"Echo\">"));
        assert!(xml.contains(
            "<method name=\"Add\"><arg name=\"left\" type=\"u\" direction=\"in\"/><arg name=\"right\" type=\"u\" direction=\"in\"/>"
        ));
        assert!(xml.contains("<method name=\"EchoState\">"));
        assert!(xml.contains(
            "<method name=\"EchoState\"><arg name=\"state\" type=\"(usas)\" direction=\"in\"/>"
        ));
        assert!(xml.contains(
            "<method name=\"EchoState2\"><arg name=\"item_count\" type=\"u\" direction=\"in\"/><arg name=\"label\" type=\"s\" direction=\"in\"/><arg name=\"tags\" type=\"as\" direction=\"in\"/><arg name=\"returned_count\" type=\"u\" direction=\"out\"/><arg name=\"returned_label\" type=\"s\" direction=\"out\"/><arg name=\"returned_tags\" type=\"as\" direction=\"out\"/>"
        ));
        assert!(xml.contains("<arg type=\"a{sv}\" direction=\"out\"/>"));
        assert!(xml.contains("<signal name=\"StatusChanged\"><arg name=\"status\" type=\"u\"/>"));
    }

    #[tokio::test]
    async fn generated_dispatch_supports_multiple_interfaces_on_the_same_path() {
        let (client, mut server) = tokio::io::duplex(8192);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let call = call_on_interface("org.example.MacroService.Diagnostics", "GetHealth", "", &[]);
        assert!(MacroService.dispatch_alljoyn(&bus, &call).await.unwrap());
        let reply = read_message(&mut server).await.unwrap();
        assert_eq!(
            reply.field(8),
            Some(&HeaderField::Signature("b".to_owned()))
        );
        assert_eq!(reply.decode_body().unwrap(), [Value::Boolean(true)]);
        bus.disconnect().await;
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

    #[tokio::test]
    async fn generated_dispatch_converts_custom_alljoyn_structs() {
        let (client, mut server) = tokio::io::duplex(8192);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let input = Value::Struct(vec![
            Value::UInt32(17),
            Value::String("active".to_owned()),
            Value::Array {
                element_type: alljoyn::SignatureType::String,
                values: vec![Value::String("connected".to_owned())],
            },
        ]);
        let call = call("EchoState", "(usas)", &[input.clone()]);
        assert!(MacroService.dispatch_alljoyn(&bus, &call).await.unwrap());
        let reply = read_message(&mut server).await.unwrap();
        assert_eq!(
            reply.field(8),
            Some(&HeaderField::Signature("(usas)".to_owned()))
        );
        assert_eq!(reply.decode_body().unwrap(), [input]);
        bus.disconnect().await;
    }

    #[tokio::test]
    async fn generated_dispatch_uses_flat_signature_for_separate_arguments() {
        let (client, mut server) = tokio::io::duplex(8192);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let input = vec![
            Value::UInt32(17),
            Value::String("active".to_owned()),
            Value::Array {
                element_type: alljoyn::SignatureType::String,
                values: vec![Value::String("connected".to_owned())],
            },
        ];
        let call = call("EchoState2", "usas", &input);
        assert!(MacroService.dispatch_alljoyn(&bus, &call).await.unwrap());
        let reply = read_message(&mut server).await.unwrap();
        assert_eq!(
            reply.field(8),
            Some(&HeaderField::Signature("usas".to_owned()))
        );
        assert_eq!(reply.decode_body().unwrap(), input);
        bus.disconnect().await;
    }

    #[test]
    fn derived_tuple_structs_round_trip_nested_values() {
        let state = NestedState(
            ServiceState {
                count: 3,
                label: "ready".to_owned(),
                tags: vec!["service".to_owned()],
            },
            vec!["a".to_owned(), "b".to_owned()],
        );
        assert_eq!(
            <NestedState as alljoyn::AllJoynValue>::signature(),
            "((usas)as)"
        );
        let value = <NestedState as alljoyn::AllJoynValue>::into_value(state).unwrap();
        assert_eq!(
            <NestedState as alljoyn::AllJoynValue>::from_value(value).unwrap(),
            NestedState(
                ServiceState {
                    count: 3,
                    label: "ready".to_owned(),
                    tags: vec!["service".to_owned()],
                },
                vec!["a".to_owned(), "b".to_owned()],
            )
        );
    }

    #[tokio::test]
    async fn generated_dispatch_encodes_dictionary_variants() {
        let (client, mut server) = tokio::io::duplex(8192);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let call = call("GetMetadata", "", &[]);
        let service = MacroService;
        assert!(service.dispatch_alljoyn(&bus, &call).await.unwrap());
        let reply = read_message(&mut server).await.unwrap();
        assert_eq!(
            reply.field(8),
            Some(&HeaderField::Signature("a{sv}".to_owned()))
        );
        let body = reply.decode_body().unwrap();
        let [Value::Array { values, .. }] = body.as_slice() else {
            panic!("expected dictionary reply");
        };
        assert_eq!(
            values,
            &[Value::DictEntry(
                Box::new(Value::String("ready".to_owned())),
                Box::new(Value::Variant {
                    signature: alljoyn::SignatureType::Boolean,
                    value: Box::new(Value::Boolean(true)),
                }),
            )]
        );
        bus.disconnect().await;
    }
}
