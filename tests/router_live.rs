use alljoyn::{
    BusAttachment, CancelFindAdvertisedNameReply, DiscoveryEvent, Endian, FindAdvertisedNameReply,
    HeaderField, Message, MessageType, ReleaseNameReply, RequestNameReply, SessionOptions,
    SessionPortEvent, SignatureType, Value, REQUEST_NAME_DO_NOT_QUEUE,
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires a live AllJoyn router listening on 127.0.0.1:9955"]
async fn client_discovers_an_advertised_service_on_live_router() {
    let advertiser = BusAttachment::new();
    advertiser
        .connect_tcp(("127.0.0.1", 9955))
        .await
        .expect("connect to AllJoyn router at 127.0.0.1:9955");

    let discoverer = BusAttachment::new();
    discoverer
        .connect_tcp(("127.0.0.1", 9955))
        .await
        .expect("connect second client to AllJoyn router");

    let name = format!("org.example.RustProbe{}", advertiser.global_guid());
    let request_reply = match advertiser
        .request_name(&name, REQUEST_NAME_DO_NOT_QUEUE)
        .await
    {
        Ok(reply) => reply,
        Err(error) => {
            advertiser.disconnect().await;
            discoverer.disconnect().await;
            panic!("RequestName failed: {error}");
        }
    };

    if request_reply != RequestNameReply::PrimaryOwner {
        advertiser.disconnect().await;
        discoverer.disconnect().await;
        panic!("expected primary ownership of {name}, got {request_reply:?}");
    }

    assert_eq!(
        call_advertise_name(&advertiser, "AdvertiseName", &name).await,
        1
    );

    let (find_reply, mut discovery) = discoverer
        .find_advertised_name("")
        .await
        .expect("FindAdvertisedName");
    assert_eq!(find_reply, FindAdvertisedNameReply::Success);

    let event = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = discovery.recv().await.expect("receive discovery event");
            if matches!(
                &event,
                DiscoveryEvent::FoundAdvertisedName {
                    name: found_name,
                    name_prefix,
                    transport,
                } if found_name == &name && name_prefix.is_empty() && *transport != 0
            ) {
                break event;
            }
        }
    })
    .await
    .expect("timed out waiting for FoundAdvertisedName");
    assert!(matches!(
        event,
        DiscoveryEvent::FoundAdvertisedName {
            name: found_name,
            name_prefix,
            transport,
        } if found_name == name && name_prefix.is_empty() && transport != 0
    ));

    assert_eq!(
        discoverer
            .cancel_find_advertised_name("")
            .await
            .expect("CancelFindAdvertisedName"),
        CancelFindAdvertisedNameReply::Success
    );
    assert_eq!(
        call_advertise_name(&advertiser, "CancelAdvertiseName", &name).await,
        1
    );

    let release_result = advertiser.release_name(&name).await;
    discoverer.disconnect().await;
    advertiser.disconnect().await;
    assert_eq!(
        release_result.expect("ReleaseName"),
        ReleaseNameReply::Released
    );
}

#[tokio::test]
#[ignore = "requires a live AllJoyn router listening on 127.0.0.1:9955"]
async fn client_introspects_and_calls_a_method_on_live_router() {
    let bus = BusAttachment::new();
    bus.connect_tcp(("127.0.0.1", 9955))
        .await
        .expect("connect to AllJoyn router at 127.0.0.1:9955");

    let proxy = bus.proxy_object("org.freedesktop.DBus", "/org/freedesktop/DBus");
    let xml = tokio::time::timeout(Duration::from_secs(5), proxy.introspect())
        .await
        .expect("timed out waiting for D-Bus introspection")
        .expect("introspect bus daemon");
    assert!(xml.contains("org.freedesktop.DBus"));

    let names = tokio::time::timeout(
        Duration::from_secs(5),
        proxy.call_method("org.freedesktop.DBus", "ListNames", "", &[]),
    )
    .await
    .expect("timed out waiting for ListNames")
    .expect("call ListNames");
    let [Value::Array {
        element_type: SignatureType::String,
        values,
    }] = names.as_slice()
    else {
        panic!("ListNames returned an unexpected signature");
    };
    let unique_name = bus.unique_name().expect("router assigned a unique name");
    assert!(values.contains(&Value::String(unique_name)));

    bus.disconnect().await;
}

#[tokio::test]
#[ignore = "requires a live AllJoyn router listening on 127.0.0.1:9955"]
async fn service_replies_to_calls_and_emits_signals_via_live_router() {
    let service = BusAttachment::new();
    service
        .connect_tcp(("127.0.0.1", 9955))
        .await
        .expect("connect service to AllJoyn router");
    let client = BusAttachment::new();
    client
        .connect_tcp(("127.0.0.1", 9955))
        .await
        .expect("connect client to AllJoyn router");

    let (session_port, mut hosted_sessions) = service
        .bind_session_port(0, SessionOptions::default())
        .await
        .expect("bind service session port");
    let service_name = format!("org.example.RustService{}", service.global_guid());
    assert_eq!(
        service
            .request_name(&service_name, REQUEST_NAME_DO_NOT_QUEUE)
            .await
            .expect("request service name"),
        RequestNameReply::PrimaryOwner
    );

    let service_sender = service.unique_name().expect("service has unique name");
    let join_future = client.join_session(&service_sender, session_port);
    tokio::pin!(join_future);
    let join_request = tokio::select! {
        result = &mut join_future => panic!("JoinSession completed before service accepted it: {result:?}"),
        event = tokio::time::timeout(Duration::from_secs(5), hosted_sessions.recv()) => {
            match event.expect("timed out waiting for JoinSession request").expect("receive session event") {
                SessionPortEvent::JoinRequested(request) => request,
                other => panic!("expected JoinRequested event, got {other:?}"),
            }
        }
    };
    assert_eq!(join_request.session_port, session_port);
    assert_eq!(
        join_request.joiner,
        client.unique_name().expect("client has unique name")
    );
    hosted_sessions
        .respond_to_join(&join_request, true)
        .await
        .expect("accept session join");
    let session_id = tokio::time::timeout(Duration::from_secs(5), &mut join_future)
        .await
        .expect("timed out waiting for JoinSession reply")
        .expect("join service session");
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), hosted_sessions.recv())
            .await
            .expect("timed out waiting for SessionJoined")
            .expect("receive SessionJoined"),
        SessionPortEvent::Joined { session_id: joined_id, .. } if joined_id == session_id
    ));

    let mut signals = client
        .subscribe_signal(
            Some(&service_sender),
            "/org/example/Service",
            "org.example.Service",
            "Changed",
            Some(session_id),
        )
        .await
        .expect("subscribe to service signal");

    let proxy = client
        .proxy_object(&service_name, "/org/example/Service")
        .with_session_id(session_id);
    let call_arguments = [Value::String("hello device".to_owned())];
    let call_future = proxy.call_method("org.example.Service", "Echo", "s", &call_arguments);
    tokio::pin!(call_future);
    let call = tokio::select! {
        result = &mut call_future => panic!("method call returned before service received it: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let message = service.receive().await?;
                if message.message_type == MessageType::MethodCall
                    && message.field(3) == Some(&HeaderField::Member("Echo".to_owned()))
                {
                    break Ok::<_, alljoyn::BusError>(message);
                }
            }
        }) => {
            result.expect("timed out receiving method call").expect("receive method call")
        }
    };
    assert_eq!(
        call.decode_body()
            .expect("decode incoming method arguments"),
        [Value::String("hello device".to_owned())]
    );
    service
        .reply_to_method_call(&call, "s", &[Value::String("hello client".to_owned())])
        .await
        .expect("send method reply");

    let result = tokio::time::timeout(Duration::from_secs(5), &mut call_future)
        .await
        .expect("timed out waiting for method reply");
    assert_eq!(
        result.expect("call Echo"),
        [Value::String("hello client".to_owned())]
    );

    service
        .emit_signal(
            "/org/example/Service",
            "org.example.Service",
            "Changed",
            "u",
            &[Value::UInt32(73)],
            Some(session_id),
        )
        .await
        .expect("emit global signal");
    let signal = tokio::time::timeout(Duration::from_secs(5), signals.recv())
        .await
        .expect("timed out waiting for signal")
        .expect("receive signal");
    assert_eq!(
        signal.decode_body().expect("decode signal"),
        [Value::UInt32(73)]
    );

    signals.unsubscribe().await.expect("unsubscribe signal");
    client
        .leave_session(session_id)
        .await
        .expect("leave service session");
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), hosted_sessions.recv())
            .await
            .expect("timed out waiting for SessionLost")
            .expect("receive SessionLost"),
        SessionPortEvent::Lost { session_id: lost_id, .. } if lost_id == session_id
    ));
    service
        .unbind_session_port(session_port)
        .await
        .expect("unbind service session port");
    let release = service.release_name(&service_name).await;
    client.disconnect().await;
    service.disconnect().await;
    assert_eq!(
        release.expect("release service name"),
        ReleaseNameReply::Released
    );
}

async fn call_advertise_name(bus: &BusAttachment, member: &str, name: &str) -> u32 {
    let mut body = Vec::new();
    body.extend_from_slice(&(name.len() as u32).to_le_bytes());
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.resize((body.len() + 1) & !1, 0);
    body.extend_from_slice(&u16::MAX.to_le_bytes());

    let reply = bus
        .call(Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 0,
            fields: vec![
                HeaderField::Path("/org/alljoyn/Bus".to_owned()),
                HeaderField::Interface("org.alljoyn.Bus".to_owned()),
                HeaderField::Member(member.to_owned()),
                HeaderField::Destination("org.alljoyn.Bus".to_owned()),
                HeaderField::Signature("sq".to_owned()),
            ],
            body,
        })
        .await
        .expect(member);
    assert_eq!(reply.message_type, MessageType::MethodReturn);
    let args = reply.decode_body().expect(member);
    let [Value::UInt32(disposition)] = args.as_slice() else {
        panic!("invalid {member} response");
    };
    *disposition
}
