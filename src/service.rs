use crate::{
    BusAttachment, BusError, ReleaseNameReply, RequestNameReply, SessionOptions,
    SessionPortReceiver, SignatureType, Value, REQUEST_NAME_DO_NOT_QUEUE,
};

/// A service name, session port, and receiver registered with the router.
///
/// Call `unregister` during shutdown to cancel the advertisement, release the
/// name, and unbind the session port.
pub struct ServiceRegistration<'a> {
    pub name: String,
    pub session_port: u16,
    pub sessions: SessionPortReceiver<'a>,
    bus: &'a BusAttachment,
}

impl ServiceRegistration<'_> {
    pub async fn unregister(self) -> Result<(), BusError> {
        cleanup_service(self.bus, &self.name, self.session_port, true, true).await
    }
}

impl BusAttachment {
    /// Registers and announces a service object at one AllJoyn object path.
    pub async fn register_service<'a>(
        &'a self,
        name: &str,
        object_path: &str,
        interfaces: &[&str],
    ) -> Result<ServiceRegistration<'a>, BusError> {
        let (session_port, sessions) = self.bind_session_port(0, SessionOptions::default()).await?;
        let mut owns_name = false;
        let mut advertised = false;
        let setup = async {
            let request = self.request_name(name, REQUEST_NAME_DO_NOT_QUEUE).await?;
            if request != RequestNameReply::PrimaryOwner {
                return Err(BusError::ServiceNameUnavailable(name.to_owned()));
            }
            owns_name = true;
            advertise_name(self, name).await?;
            advertised = true;
            announce_about(self, session_port, object_path, interfaces).await?;
            Ok(())
        }
        .await;

        if let Err(error) = setup {
            return match cleanup_service(self, name, session_port, advertised, owns_name).await {
                Ok(()) => Err(error),
                Err(cleanup_error) => Err(cleanup_error),
            };
        }
        Ok(ServiceRegistration {
            name: name.to_owned(),
            session_port,
            sessions,
            bus: self,
        })
    }
}

async fn advertise_name(bus: &BusAttachment, name: &str) -> Result<(), BusError> {
    let reply = bus
        .proxy_object("org.alljoyn.Bus", "/org/alljoyn/Bus")
        .call_method(
            "org.alljoyn.Bus",
            "AdvertiseName",
            "sq",
            &[Value::String(name.to_owned()), Value::UInt16(u16::MAX)],
        )
        .await?;
    let [Value::UInt32(1)] = reply.as_slice() else {
        return Err(BusError::InvalidRouterReply(
            "AdvertiseName did not return success",
        ));
    };
    Ok(())
}

async fn cancel_advertise_name(bus: &BusAttachment, name: &str) -> Result<(), BusError> {
    let reply = bus
        .proxy_object("org.alljoyn.Bus", "/org/alljoyn/Bus")
        .call_method(
            "org.alljoyn.Bus",
            "CancelAdvertiseName",
            "sq",
            &[Value::String(name.to_owned()), Value::UInt16(u16::MAX)],
        )
        .await?;
    let [Value::UInt32(1)] = reply.as_slice() else {
        return Err(BusError::InvalidRouterReply(
            "CancelAdvertiseName did not return success",
        ));
    };
    Ok(())
}

async fn announce_about(
    bus: &BusAttachment,
    session_port: u16,
    object_path: &str,
    interfaces: &[&str],
) -> Result<(), BusError> {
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
                    Value::ObjectPath(object_path.to_owned()),
                    Value::Array {
                        element_type: string_type,
                        values: interfaces
                            .iter()
                            .map(|interface| Value::String((*interface).to_owned()))
                            .collect(),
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

async fn cleanup_service(
    bus: &BusAttachment,
    name: &str,
    session_port: u16,
    advertised: bool,
    owns_name: bool,
) -> Result<(), BusError> {
    let mut first_error = None;
    if advertised {
        if let Err(error) = cancel_advertise_name(bus, name).await {
            first_error = Some(error);
        }
    }

    if owns_name {
        match bus.release_name(name).await {
            Ok(ReleaseNameReply::Released) => {}
            Ok(_) => {
                first_error.get_or_insert(BusError::InvalidRouterReply(
                    "ReleaseName did not return success",
                ));
            }
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    if let Err(error) = bus.unbind_session_port(session_port).await {
        first_error.get_or_insert(error);
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{encode_body, read_message, Endian, HeaderField, Message, MessageType};
    use tokio::io::{duplex, AsyncWriteExt};

    fn method_return(request: &Message, signature: &str, values: &[Value]) -> Message {
        Message {
            endian: Endian::Little,
            message_type: MessageType::MethodReturn,
            flags: 0,
            version: 1,
            serial: 100,
            fields: vec![
                HeaderField::ReplySerial(request.serial),
                HeaderField::Signature(signature.to_owned()),
            ],
            body: encode_body(Endian::Little, signature, values).unwrap(),
        }
    }

    async fn expect_call(
        server: &mut tokio::io::DuplexStream,
        member: &str,
        signature: &str,
        values: &[Value],
        reply_signature: &str,
        reply_values: &[Value],
    ) {
        let request = read_message(server).await.unwrap();
        assert_eq!(
            request.field(3),
            Some(&HeaderField::Member(member.to_owned()))
        );
        assert_eq!(
            request.field(8),
            Some(&HeaderField::Signature(signature.to_owned()))
        );
        assert_eq!(request.decode_body().unwrap(), values);
        let reply = method_return(&request, reply_signature, reply_values);
        server.write_all(&reply.encode().unwrap()).await.unwrap();
    }

    #[tokio::test]
    async fn registration_binds_advertises_announces_and_cleans_up() {
        let (client, mut server) = duplex(16_384);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            expect_call(
                &mut server,
                "BindSessionPort",
                "qa{sv}",
                &[
                    Value::UInt16(0),
                    crate::bus::session_options(SessionOptions::default()),
                ],
                "uq",
                &[Value::UInt32(1), Value::UInt16(42)],
            )
            .await;
            expect_call(
                &mut server,
                "RequestName",
                "su",
                &[
                    Value::String("org.example.TestService".to_owned()),
                    Value::UInt32(REQUEST_NAME_DO_NOT_QUEUE),
                ],
                "u",
                &[Value::UInt32(1)],
            )
            .await;
            expect_call(
                &mut server,
                "AdvertiseName",
                "sq",
                &[
                    Value::String("org.example.TestService".to_owned()),
                    Value::UInt16(u16::MAX),
                ],
                "u",
                &[Value::UInt32(1)],
            )
            .await;

            let announcement = read_message(&mut server).await.unwrap();
            assert_eq!(announcement.message_type, MessageType::Signal);
            assert_eq!(
                announcement.field(1),
                Some(&HeaderField::Path("/About".to_owned()))
            );
            assert_eq!(
                announcement.field(2),
                Some(&HeaderField::Interface("org.alljoyn.About".to_owned()))
            );
            assert_eq!(
                announcement.field(3),
                Some(&HeaderField::Member("Announce".to_owned()))
            );
            assert_eq!(
                announcement.field(8),
                Some(&HeaderField::Signature("qqa(oas)a{sv}".to_owned()))
            );
            assert_eq!(announcement.flags & 0x30, 0x30);
            let announcement_arguments = announcement.decode_body().unwrap();
            let [Value::UInt16(1), Value::UInt16(42), Value::Array { values, .. }, Value::Array {
                values: metadata, ..
            }] = announcement_arguments.as_slice()
            else {
                panic!("unexpected About.Announce body");
            };
            assert_eq!(values.len(), 1);
            assert_eq!(metadata.len(), 2);

            expect_call(
                &mut server,
                "CancelAdvertiseName",
                "sq",
                &[
                    Value::String("org.example.TestService".to_owned()),
                    Value::UInt16(u16::MAX),
                ],
                "u",
                &[Value::UInt32(1)],
            )
            .await;
            expect_call(
                &mut server,
                "ReleaseName",
                "s",
                &[Value::String("org.example.TestService".to_owned())],
                "u",
                &[Value::UInt32(1)],
            )
            .await;
            expect_call(
                &mut server,
                "UnbindSessionPort",
                "q",
                &[Value::UInt16(42)],
                "u",
                &[Value::UInt32(1)],
            )
            .await;
        });

        let registration = bus
            .register_service(
                "org.example.TestService",
                "/org/example/TestService",
                &["org.example.Test"],
            )
            .await
            .unwrap();
        assert_eq!(registration.session_port, 42);
        registration.unregister().await.unwrap();
        server_task.await.unwrap();
        bus.disconnect().await;
    }
}
