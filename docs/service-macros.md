# Services avec macros

Le crate `alljoyn-macros` fournit un premier niveau déclaratif pour les services.
Une annotation sur le struct fixe le nom de bus et le chemin de l'objet ;
`#[alljoyn_service_impl]` collecte les méthodes et signaux déclarés dans son
bloc `impl`.

```rust
use alljoyn::{
    alljoyn_service, alljoyn_service_impl, BusAttachment, BusError,
};

#[alljoyn_service(
    name = "org.example.Greeter",
    path = "/org/example/Greeter"
)]
struct Greeter;

#[alljoyn_service_impl]
impl Greeter {
    #[alljoyn_method(interface = "org.example.Greeter", name = "Echo")]
    async fn echo(&self, text: String) -> Result<String, String> {
        Ok(text)
    }

    #[alljoyn_signal(interface = "org.example.Greeter", name = "Greeted")]
    async fn greeted(
        &self,
        bus: &BusAttachment,
        text: String,
    ) -> Result<(), BusError> {
        unreachable!("the macro generates this signal emitter")
    }
}
```

Le struct reste l'état applicatif. La macro génère `alljoyn_introspection_xml`,
`register_alljoyn` et `dispatch_alljoyn`. L'enregistrement lie un port de
session, prend et annonce le nom, puis publie les interfaces par
`About.Announce`. `ServiceRegistration::unregister` annule l'annonce, libère le
nom et délie le port. Le répartiteur répond également à
`org.freedesktop.DBus.Introspectable.Introspect`.

La boucle Tokio reste sous le contrôle de l'application afin qu'elle puisse
choisir comment traiter les événements de session et quand s'arrêter :

```rust,ignore
let mut registration = service.register_alljoyn(&bus).await?;
loop {
    tokio::select! {
        message = bus.receive() => {
            let message = message?;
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
            if let SessionPortEvent::JoinRequested(request) = event? {
                registration.sessions.respond_to_join(&request, true).await?;
            }
        }
    }
}
registration.unregister().await?;
```

L'exemple exécutable complet est
[`examples/macro_service.rs`](../examples/macro_service.rs) :

```sh
cargo run --example macro_service -- 127.0.0.1:9955
```

## Conversions de cette première version

Les méthodes doivent être `async`, utiliser `&self`, et annoter chaque membre
avec `#[alljoyn_method(interface = "...")]`. Un nom AllJoyn différent du nom
Rust peut être donné avec `name = "..."`. Les types actuellement convertis sont
`String`, `bool`, les entiers signés/non signés jusqu'à 64 bits, `f64` et
`Vec<T>` homogène pour un type pris en charge.

Les signaux utilisent `#[alljoyn_signal(...)]` et génèrent un émetteur global
qui prend `&BusAttachment` en second paramètre. Le corps de la fonction annotée
est remplacé par le code d'émission ; il sert de déclaration de signature.

Les dictionnaires, variants, structs Rust composés, signaux ciblés sur une
session, et le dispatch concurrent/mutable restent à ajouter. Les méthodes
retournant `Result<T, E>` envoient une erreur AllJoyn si `E` implémente
`Display`.
