# Découvrir un service et appeler une méthode distante

Ce guide montre comment découvrir un service AllJoyn, trouver l'objet qui
implémente une interface, lire son introspection, puis appeler une méthode avec
`BusAttachment` et `ProxyObject`.

## Découverte et chemins d'objets

`find_advertised_name(prefix)` émet des événements `FoundAdvertisedName` et
`LostAdvertisedName`. Le signal `FoundAdvertisedName` contient le nom annoncé,
le transport et le préfixe, mais **pas** les chemins d'objets ni les interfaces.

Pour obtenir les chemins et le port de session, abonne-toi d'abord aux annonces
About, puis appelle `who_implements()`. Les événements
`About.Announce` contiennent les chemins et interfaces exposés par le service.
Les chemins annoncés servent ensuite à l'introspection. Il faut rejoindre le
port de session annoncé avant d'appeler les objets de l'application : un appel
sans session peut être refusé par le routeur (`org.alljoyn.Bus.Blocked`).

Les services qui n'émettent pas `About.Announce` ne fournissent pas ces
informations par cette API ; il faut alors connaître leur port et leurs chemins
par une autre source.

`join_session(host, port)` utilise les options par défaut. Pour demander des
options ou transports spécifiques, utilise `join_session_with_options` :

```rust
use alljoyn::SessionOptions;

let session_id = bus
    .join_session_with_options(
        &announcement.sender,
        announcement.session_port,
        SessionOptions {
            transports: 0x0004,
            proximity: 0x01,
            ..SessionOptions::default()
        },
    )
    .await?;
```

Les autres champs (`traffic`, `is_multipoint` et `name_transfer`) sont aussi
configurables. Le routeur et le service distant peuvent refuser une demande
incompatible ; l'API renvoie alors une erreur.

Le nom de `FoundAdvertisedName` et le `sender` d'`About.Announce` peuvent être
différents : le premier est souvent un nom annoncé, le second le nom unique du
client distant. `AboutAnnouncement.sender` est celui à utiliser pour
`join_session` et `proxy_object`. Pour relier un nom annoncé à son propriétaire,
tu peux appeler `GetNameOwner` sur le service D-Bus :

```rust
let owner = bus
    .proxy_object("org.freedesktop.DBus", "/org/freedesktop/DBus")
    .call_method(
        "org.freedesktop.DBus",
        "GetNameOwner",
        "s",
        &[Value::String(advertised_name.to_owned())],
    )
    .await?;
```

La réponse attendue est `[Value::String(owner_unique_name)]`.

## Exemple complet

L'exemple ci-dessous cible un nom annoncé précis, retrouve son propriétaire
unique, puis choisit l'objet qui implémente `org.example.Control`. Remplace le
nom, l'interface, le membre `SetMode`, sa signature `"s"` et l'argument par les
valeurs de ton service.

```rust,no_run
use std::{error::Error, io};

use alljoyn::{BusAttachment, DiscoveryEvent, FindAdvertisedNameReply, Value};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let advertised_name = "org.example.Service";
    let wanted_interface = "org.example.Control";
    let bus = BusAttachment::new();
    bus.connect_tcp("127.0.0.1:9955").await?;

    // FoundAdvertisedName peut fournir un nom différent du sender About.
    let owners = bus
        .proxy_object("org.freedesktop.DBus", "/org/freedesktop/DBus")
        .call_method(
            "org.freedesktop.DBus",
            "GetNameOwner",
            "s",
            &[Value::String(advertised_name.to_owned())],
        )
        .await?;
    let [Value::String(owner)] = owners.as_slice() else {
        return Err(io::Error::other("GetNameOwner a renvoyé une réponse inattendue").into());
    };
    let owner = owner.clone();

    // Abonne-toi avant WhoImplements pour ne pas manquer une annonce immédiate.
    let mut announcements = bus.subscribe_about_announcements();
    bus.who_implements().await?;

    let (status, mut discovery) = bus.find_advertised_name(advertised_name).await?;
    if !matches!(
        status,
        FindAdvertisedNameReply::Success | FindAdvertisedNameReply::AlreadyDiscovering
    ) {
        return Err(io::Error::other(format!(
            "FindAdvertisedName a échoué : {status:?}"
        ))
        .into());
    }

    loop {
        match discovery.recv().await? {
            DiscoveryEvent::FoundAdvertisedName { name, .. } if name == advertised_name => {
                println!("Service découvert : {name}");
                break;
            }
            DiscoveryEvent::FoundAdvertisedName { name, .. } => {
                println!("Autre service correspondant au préfixe : {name}");
            }
            DiscoveryEvent::LostAdvertisedName { name, .. } => {
                println!("Service retiré : {name}");
            }
        }
    }

    let (announcement, object_path) = loop {
        let announcement = announcements.recv().await?;
        if announcement.sender != owner {
            continue;
        }
        if let Some(object) = announcement.objects.iter().find(|object| {
            object
                .interfaces
                .iter()
                .any(|interface| interface == wanted_interface)
        }) {
            break (announcement, object.path.clone());
        }
    };

    // Le sender de About.Announce et le port annoncé identifient la session à
    // rejoindre. Chaque appel du proxy transporte ensuite le SessionId.
    let session_id = bus
        .join_session(&announcement.sender, announcement.session_port)
        .await?;
    let proxy = bus
        .proxy_object(&announcement.sender, &object_path)
        .with_session_id(session_id);

    // Vérifie l'interface, le membre et les signatures d'entrée/sortie.
    let xml = proxy.introspect().await?;
    println!("Introspection de {object_path} :\n{xml}");

    // Pour manipuler l'introspection comme un arbre typé, ajoute le crate
    // `alljoyn-introspection` à ton application et parse le XML brut :
    let node = alljoyn_introspection::parse(&xml)?;
    for interface in &node.interfaces {
        for method in &interface.methods {
            println!(
                "{}.{}({}) -> {}",
                interface.name,
                method.name,
                method.input_signature(),
                method.output_signature()
            );
        }
    }

    // Exemple : SetMode prend une chaîne (signature d'entrée "s").
    // Remplace ces valeurs par celles de la méthode que tu veux appeler.
    let call_result = proxy
        .call_method(
            wanted_interface,
            "SetMode",
            "s",
            &[Value::String("movie".to_owned())],
        )
        .await;

    // Libère la session même si l'appel distant a renvoyé une erreur.
    let leave_result = bus.leave_session(session_id).await;
    let return_values = call_result?;
    leave_result?;
    println!("Valeurs de retour : {return_values:?}");

    bus.cancel_find_advertised_name(advertised_name).await?;
    bus.cancel_who_implements().await?;
    bus.disconnect().await;
    Ok(())
}
```

Le programme fourni avec le dépôt automatise le même parcours pour chaque
annonce About :

```sh
cargo run --example discover_and_introspect -- 127.0.0.1:9955
```

## Signatures et valeurs

`call_method(interface, member, signature, arguments)` attend la signature des
**arguments d'entrée** et une valeur `Value` correspondante pour chaque type.
Les types les plus courants sont `y` (`Byte`), `b` (`Boolean`), `n` (`Int16`),
`q` (`UInt16`), `i` (`Int32`), `u` (`UInt32`), `x` (`Int64`), `t` (`UInt64`),
`d` (`Double`), `s` (`String`), `o` (`ObjectPath`), `g` (`Signature`) et `v`
(`Variant`). `a` désigne un tableau et `(…)` une structure.

Par exemple, une méthode prenant un entier non signé puis une chaîne utilise
la signature `"us"` et deux valeurs :

```rust
let values = proxy
    .call_method(
        "org.example.Control",
        "SetValue",
        "us",
        &[Value::UInt32(7), Value::String("mode".to_owned())],
    )
    .await?;
```

La réponse est un `Vec<Value>` décodé selon la signature renvoyée par le service.
Vérifie ses éléments selon la signature de sortie indiquée par l'introspection :

```rust
match values.as_slice() {
    [Value::Boolean(ok)] => println!("Résultat : {ok}"),
    other => println!("Réponse inattendue : {other:?}"),
}
```

Dans le XML, les arguments `direction="in"` forment la signature passée à
`call_method`; les arguments `direction="out"` décrivent les valeurs retournées.
Par exemple, une méthode avec un seul argument `u` en entrée et un `u` en sortie
se lit et s'appelle ainsi :

```rust
let values = proxy
    .call_method(
        "org.example.Control",
        "SetVolume",
        "u",
        &[Value::UInt32(50)],
    )
    .await?;
let [Value::UInt32(actual_volume)] = values.as_slice() else {
    return Err("signature de réponse inattendue".into());
};
println!("Volume appliqué : {actual_volume}");
```

Si l'appel renvoie `BusError::RemoteError`, vérifie notamment le nom d'interface,
le membre, le chemin, la signature et le fait que le proxy a été créé avec le
`SessionId` obtenu par `join_session`.

## Délais et annulation des appels

`call` et `call_method` attendent sans limite de temps par défaut. Pour borner
l'attente, utilise `BusAttachment::call_with_timeout` ou
`ProxyObject::call_method_with_timeout` :

```rust,ignore
let values = proxy
    .call_method_with_timeout(
        "org.example.Control",
        "GetState",
        "",
        &[],
        std::time::Duration::from_secs(2),
    )
    .await?;
```

À l'expiration, l'appel renvoie `BusError::Timeout`. Les appels sont aussi
annulables en abandonnant leur future ou en annulant la tâche Tokio qui l'exécute :
l'entrée de réponse en attente est immédiatement retirée. `disconnect()` et la
destruction de `BusAttachment` réveillent les appels encore en attente avec une
erreur de connexion fermée. L'annulation arrête l'attente locale ; elle ne peut
pas garantir que le service distant ait interrompu le traitement déjà commencé.

L'erreur distante expose son nom d'origine (`error_name`), son texte éventuel
(`message`) et sa classification (`kind`). Les erreurs D-Bus standard sont
classées dans `RemoteErrorKind::Standard`; les noms AllJoyn connus, notamment
`org.alljoyn.Bus.ErStatus`, `org.alljoyn.Daemon.ErStatus` et
`org.alljoyn.Error.*`, sont classés dans `RemoteErrorKind::AllJoyn`. Les noms
inconnus et le texte du pair sont conservés sans traduction :

```rust,ignore
if let Err(BusError::RemoteError(error)) = result {
    eprintln!("{}: {}", error.error_name, error.message.as_deref().unwrap_or(""));
}
```

Les refus reçus pendant `Hello` sont exposés sous
`BusError::RouterRejected(RemoteError)` avec les mêmes détails.

La classification suit les noms d'erreur standard du
[protocole D-Bus](https://dbus.freedesktop.org/doc/dbus-specification.html)
et les noms `ErStatus` déclarés par
[AllJoyn Core](https://github.com/alljoyn/core-alljoyn/blob/master/alljoyn_core/inc/alljoyn/AllJoynStd.h).

## Recevoir un signal du service

Après avoir rejoint la session, inscris une règle de signal avec l'émetteur,
le chemin, l'interface et le membre indiqués par le service. Le routeur est
enregistré via `AddMatch` avant que `subscribe_signal` ne renvoie son récepteur.
Pour un signal de session, passe le même `session_id` que pour le proxy :

```rust
let mut signals = bus
    .subscribe_signal(
        Some(&announcement.sender),
        &object_path,
        "org.example.Control",
        "VolumeChanged",
        Some(session_id),
    )
    .await?;

let signal = signals.recv().await?;
let arguments = signal.decode_body()?;
match arguments.as_slice() {
    [Value::UInt32(volume)] => println!("Nouveau volume : {volume}"),
    other => println!("Arguments de signal inattendus : {other:?}"),
}

signals.unsubscribe().await?;
```

La signature des arguments est incluse dans le message signal et
`decode_body()` la décode automatiquement. Pour un signal sans session, passe
`None` comme `session_id`. Appelle `unsubscribe()` quand tu n'as plus besoin du
récepteur afin de retirer la règle auprès du routeur.
