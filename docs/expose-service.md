# Exposer un service avec les primitives bas niveau

L'API bas niveau permet déjà de recevoir les messages entrants, de répondre à
un appel de méthode avec des arguments typés et d'émettre des signaux. Le code
applicatif choisit lui-même les interfaces et membres à implémenter :

1. Connecter un `BusAttachment` au routeur.
2. Lier un port de session avec `bind_session_port`.
3. Prendre un nom de bus avec `request_name`.
4. Annoncer ce nom avec `org.alljoyn.Bus.AdvertiseName` pour qu'il apparaisse
   dans la découverte.
5. Emettre `About.Announce` comme signal sessionless pour publier le port de
   session et les chemins/interfaces introspectables.
6. Lire les messages avec `receive()` et distribuer les appels selon leurs
   champs `Path`, `Interface` et `Member`.
7. Accepter ou refuser les demandes entrantes via `SessionPortReceiver`.
8. Répondre avec `reply_to_method_call` ou `reply_with_error`.
9. Emettre des signaux avec `emit_signal`.

L'exemple exécutable complet se trouve dans
[`examples/expose_service.rs`](../examples/expose_service.rs) :

```sh
cargo run --example expose_service -- 127.0.0.1:9955
```

Il expose l'introspection `org.freedesktop.DBus.Introspectable.Introspect`,
`org.example.Service.Echo(s)`, émet périodiquement
`org.example.Service.StatusChanged(u)` en broadcast global et s'arrête avec
Ctrl-C. Il annonce aussi `/org/example/Service` via About afin que
`discover_and_introspect` puisse rejoindre la session et afficher son XML.
L'adresse du routeur est facultative. Le XML décrit les membres fournis par cet
exemple ; il faudra le mettre à jour si tu modifies ses méthodes ou ses signaux.

## Recevoir et traiter un appel

`receive()` renvoie les messages entrants non associés à une requête locale.
Vérifie qu'il s'agit d'un `MethodCall`, puis lis les champs d'en-tête :

```rust
use alljoyn::{BusAttachment, HeaderField, MessageType, Value};

const INTROSPECTION_XML: &str = "<node><interface name=\"org.example.Service\"/></node>";

let message = bus.receive().await?;
if message.message_type == MessageType::MethodCall {
    let interface = match message.field(2) {
        Some(HeaderField::Interface(name)) => name.as_str(),
        _ => "",
    };
    let member = match message.field(3) {
        Some(HeaderField::Member(name)) => name.as_str(),
        _ => "",
    };

    if interface == "org.freedesktop.DBus.Introspectable" && member == "Introspect" {
        bus.reply_to_method_call(
            &message,
            "s",
            &[Value::String(INTROSPECTION_XML.to_owned())],
        )
        .await?;
    } else if interface == "org.example.Service" && member == "Echo" {
        let arguments = message.decode_body()?;
        if let [Value::String(text)] = arguments.as_slice() {
            bus.reply_to_method_call(
                &message,
                "s",
                &[Value::String(text.clone())],
            )
            .await?;
        } else {
            bus.reply_with_error(
                &message,
                "org.freedesktop.DBus.Error.InvalidArgs",
                "Echo attend un argument chaîne",
            )
            .await?;
        }
    }
}
```

La réponse conserve automatiquement le serial de la requête, son émetteur
comme destination et, quand elle existe, son `SessionId`. Une méthode sans
valeur de retour utilise une signature vide (`""`) et une liste vide. Une erreur
est renvoyée avec un nom d'erreur et une description.

## Emettre un signal

Pour un signal global, passe `None` en dernier argument. Il sera diffusé sans
session ; seuls les clients qui ont installé une règle de réception seront
notifiés :

```rust
bus.emit_signal(
    "/org/example/Service",
    "org.example.Service",
    "StatusChanged",
    "u",
    &[Value::UInt32(73)],
    None,
)
.await?;
```

Pour un signal destiné à une session déjà établie, passe son identifiant :

```rust
bus.emit_signal(
    "/org/example/Service",
    "org.example.Service",
    "StatusChanged",
    "u",
    &[Value::UInt32(73)],
    Some(session_id),
)
.await?;
```

Pour un signal sessionless conservé par le routeur et rejoué aux futurs
abonnés, utilise `emit_sessionless_signal`. L'exemple l'utilise pour
`About.Announce`.

Côté client, `subscribe_signal` installe une règle avant de rendre son
récepteur ; `recv()` retourne le message et `decode_body()` en décode les
arguments à partir de la signature du signal.

## Héberger une session

`bind_session_port(0, SessionOptions::default())` demande au routeur de choisir
un port logique disponible. Il renvoie le port assigné et un récepteur des
événements de cette liaison :

```rust
use alljoyn::{SessionOptions, SessionPortEvent};

let (port, mut sessions) = bus
    .bind_session_port(0, SessionOptions::default())
    .await?;
println!("Port AllJoyn annoncé : {port}");

loop {
    match sessions.recv().await? {
        SessionPortEvent::JoinRequested(request) => {
            println!("{} demande une session", request.joiner);
            sessions.respond_to_join(&request, true).await?;
        }
        SessionPortEvent::Joined {
            session_port,
            session_id,
            joiner,
        } => {
            println!("{joiner} a rejoint le port {session_port}, session {session_id}");
        }
        SessionPortEvent::Lost { session_id, reason, .. } => {
            println!("Session {session_id} terminée (raison : {reason:?})");
        }
    }
}
```

Le `JoinRequested` reçu ici est le seul endroit où répondre à `AcceptSession`.
`BusAttachment::receive()` filtre cet appel de contrôle afin qu'un répartiteur
applicatif ne renvoie pas en parallèle une seconde réponse (par exemple
`UnknownObject`), ce qui ferait échouer la jonction côté routeur.

Le service doit répondre à chaque demande `JoinRequested`. `respond_to_join`
envoie le booléen au routeur, qui termine ou refuse alors le `JoinSession`
initié par le client. `SessionJoined` confirme que la session est en place.
Utilise ensuite le `SessionId` pour répondre aux appels reçus dans la session
ou émettre des signaux destinés à cette session. `SessionPortEvent::Lost`
indique que la session n'est plus active. Au shutdown, appelle
`unbind_session_port(port)`.

`SessionOptions::default()` sélectionne le trafic messages, le mode point à
point, toute proximité et tout transport. Les champs sont publics si un service
doit préciser ces options.

Ces primitives ne déclarent pas automatiquement une interface et ne produisent
pas d'introspection XML ; la couche déclarative (par exemple des macros) reste
une étape suivante.
