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

Chaque méthode ou signal peut déclarer son interface dans son attribut. La
macro regroupe les interfaces distinctes et les expose toutes sur le chemin
unique défini par `#[alljoyn_service]`. L'exemple
[`macro_service.rs`](../examples/macro_service.rs) expose ainsi
`org.example.MacroService` et `org.example.MacroService.Diagnostics` sur
`/org/example/MacroService`.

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

## Types pris en charge

Les méthodes doivent être `async`, utiliser `&self`, et annoter chaque membre
avec `#[alljoyn_method(interface = "...")]`. Un nom AllJoyn différent du nom
Rust peut être donné avec `name = "..."`. Les types actuellement convertis sont
`String`, `bool`, `u8`, les entiers signés/non signés jusqu'à 64 bits, `f64`,
`Vec<T>` homogène, ainsi que les dictionnaires `HashMap<K, V>` et
`BTreeMap<K, V>`. Les clés de dictionnaire doivent être un type AllJoyn de base
pris en charge (`u8`, `bool`, entiers, ou `String`). Les valeurs peuvent être
des types composés, notamment des tableaux, structs et variants. Les clés
dupliquées reçues sur le bus sont rejetées plutôt que perdues silencieusement
dans la map Rust.

Les paramètres d'entrée des méthodes et les arguments des signaux apparaissent
dans l'introspection avec leur nom Rust. Pour le remplacer, ajoutez
`#[alljoyn_arg(name = "...")]` sur le paramètre concerné :

```rust,ignore
async fn set_enabled(
    &self,
    #[alljoyn_arg(name = "device_id")] id: String,
    enabled: bool,
) -> Result<(), String> {
    // ...
}
```

Le XML utilise `device_id`, `enabled` et leurs signatures comme noms/types
d'arguments. Les arguments de sortie provenant d'un type de retour n'ont pas de
nom Rust associé ; donnez-leur des noms via `out_names` sur l'attribut de la
méthode :

```rust,ignore
#[alljoyn_method(
    interface = "org.example.Greeter",
    name = "GetDevice",
    out_names("device_id", "enabled")
)]
async fn get_device(&self) -> Result<(String, bool), String> {
    // ...
}
```

Le nombre de noms doit correspondre au nombre d'arguments de sortie (ici deux).
Pour un retour tuple, chaque élément reçoit le nom correspondant dans l'ordre.

Un struct Rust nommé ou tuple peut être converti en struct AllJoyn positionnel
avec `#[derive(AllJoynValue)]`. L'ordre des champs détermine l'ordre des valeurs
sur le fil ; chaque champ doit lui-même implémenter `AllJoynValue` :

```rust,ignore
use alljoyn::AllJoynValue;

#[derive(AllJoynValue)]
struct Position {
    x: i32,
    y: i32,
}

#[derive(AllJoynValue)]
struct Snapshot(String, Vec<Position>);
```

`Position` utilise la signature `(ii)` et `Snapshot` la signature `(sa(ii))`.
Les structs unitaires, les enums et les unions n'ont pas de représentation
générée. Serde n'est pas nécessaire : ce derive produit directement la
signature AllJoyn statique et les conversions correspondantes.

`AllJoynVariant::new(value)` construit un variant typé ; `into_inner::<T>()`
vérifie sa signature avant de convertir la valeur. Le wrapper s'utilise aussi
comme valeur de dictionnaire, par exemple `HashMap<String, AllJoynVariant>` avec
la signature `a{sv}`.

Un tuple retourné par une méthode représente plusieurs arguments de sortie,
dont les signatures sont concaténées. Ainsi, `Result<(u32, String, Vec<String>),
String>` produit la signature de sortie `usas`. À l'inverse, un struct dérivé
avec `AllJoynValue` reste une valeur AllJoyn unique, avec sa signature entre
parenthèses, par exemple `(usas)`. Les retours-tuples de deux à huit valeurs
sont pris en charge.

Les signaux utilisent `#[alljoyn_signal(...)]` et génèrent un émetteur global
qui prend `&BusAttachment` en second paramètre. Le corps de la fonction annotée
est remplacé par le code d'émission ; il sert de déclaration de signature.

Les signaux ciblés sur une session et le dispatch concurrent/mutable restent à
ajouter. Les méthodes retournant `Result<T, E>` envoient une erreur AllJoyn si
`E` implémente `Display`.
