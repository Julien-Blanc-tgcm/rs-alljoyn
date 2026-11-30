# Clients avec macros

Le crate `alljoyn-client-macros` fournit un niveau déclaratif pour les clients
AllJoyn. Il s'appuie sur `ProxyObject::call_method` et `subscribe_signal`, mais
génère des méthodes typées et des récepteurs de signaux typés à partir d'une
description Rust.

Le crate est réexporté par `alljoyn` : les macros `alljoyn_client` et
`alljoyn_client_impl` sont donc accessibles directement depuis `alljoyn`.

## Déclarer un client

```rust
use alljoyn::{
    alljoyn_client, alljoyn_client_impl, BusAttachment, BusError, Signal,
};

#[alljoyn_client(
    name = "org.example.Greeter",
    path = "/org/example/Greeter"
)]
struct GreeterClient;

#[alljoyn_client_impl]
impl GreeterClient {
    #[alljoyn_call(interface = "org.example.Greeter", name = "Echo")]
    async fn echo(&self, text: String) -> Result<String, BusError> {
        unreachable!("généré par la macro")
    }

    #[alljoyn_call(interface = "org.example.Greeter", name = "GetState")]
    async fn get_state(&self) -> Result<(u32, String), BusError> {
        unreachable!("généré par la macro")
    }

    #[alljoyn_signal(interface = "org.example.Greeter", name = "Greeted")]
    async fn greeted(&self, text: String) -> Result<(), BusError> {
        unreachable!("généré par la macro")
    }

    #[alljoyn_signal(interface = "org.example.Greeter", name = "Tick")]
    async fn tick(&self) -> Result<Signal<'_, ()>, BusError> {
        unreachable!("généré par la macro")
    }
}
```

Le struct doit être unitaire. `#[alljoyn_client]` ajoute des champs masqués
(bus, destination, chemin, session, filtre d'émetteur) et un paramètre de durée
de vie. La macro génère aussi :

- `GreeterClient::new(&bus)` : utilise le `name` et le `path` déclarés ;
- `with_destination("...")` : remplace la destination, par exemple par le nom
  unique du service ;
- `with_session_id(id)` : associe les appels et les signaux à une session ;
- `with_signal_sender("...")` : filtre les signaux par émetteur ;
- `destination()`, `path()` et `session_id()` : accesseurs de configuration.

Le filtre d'émetteur peut aussi être fixé dès la déclaration avec
`signal_sender = "..."` dans `#[alljoyn_client(...)]` ; `with_signal_sender`
permet de le remplacer à l'exécution.

`#[alljoyn_client_impl]` transforme le bloc `impl GreeterClient` en
`impl GreeterClient<'_>`. Les paramètres génériques sur le struct ou sur le bloc
`impl` ne sont pas pris en charge. Comme le proxy emprunte le bus, le type
généré porte une durée de vie : dans une signature explicite, écrivez par
exemple `&GreeterClient<'_>`.

## Appeler des méthodes

```rust
let bus = BusAttachment::new();
bus.connect_tcp("127.0.0.1:9955").await?;

let client = GreeterClient::new(&bus);
let echo = client.echo("hello".to_owned()).await?;
let (count, label) = client.get_state().await?;
```

Chaque paramètre Rust est converti avec `AllJoynValue` et sa signature est
concaténée. Le type de retour doit être un `Result<T, E>` ; `E` doit implémenter
`From<BusError>` pour recevoir les erreurs de connexion, de décodage et les
erreurs distantes.

Le type `T` suit les mêmes règles que les sorties de méthodes des services :

- `()` représente une méthode sans valeur de retour ;
- un type simple (`String`, `u32`, etc.) représente un seul argument de sortie ;
- un tuple (`(u32, String)`, ...) représente plusieurs arguments de sortie ;
- un struct dérivé avec `#[derive(AllJoynValue)]` représente un seul struct
  AllJoyn, avec une signature entre parenthèses.

Pour ajouter un délai, le client peut être utilisé avec un futur borné par
`tokio::time::timeout` :

```rust
let echo = tokio::time::timeout(
    std::time::Duration::from_secs(2),
    client.echo("hello".to_owned()),
)
.await??;
```

## S'enregistrer sur des signaux typés

Avec des paramètres, ceux-ci déclarent le payload du signal. La macro retire les
paramètres de la méthode générée et remplace son type de retour par
`Result<TypedSignalReceiver<'_, Payload>, BusError>` ; le type de retour écrit
dans la déclaration sert uniquement de placeholder et est ignoré :

```rust
let mut greeted = client.greeted().await?;
let text: String = greeted.recv().await?;
greeted.unsubscribe().await?;
```

Ici `greeted` est un `TypedSignalReceiver<'_, String>`. Pour un signal à
plusieurs arguments, le payload est un tuple :

```rust
#[alljoyn_signal(interface = "org.example.Greeter", name = "StateChanged")]
async fn state_changed(
    &self,
    count: u32,
    label: String,
) -> Result<(), BusError> {
    unreachable!("généré par la macro")
}

// client.state_changed() renvoie un récepteur de (u32, String).
let mut changes = client.state_changed().await?;
let (count, label) = changes.recv().await?;
```

Un signal sans argument doit déclarer explicitement son type de retour avec
`Signal<'_, ()>` :

```rust
#[alljoyn_signal(interface = "org.example.Greeter", name = "Tick")]
async fn tick(&self) -> Result<Signal<'_, ()>, BusError> {
    unreachable!("généré par la macro")
}
```

Le récepteur retourné par `recv()` décode le corps du message avec
`AllJoynOutput::from_values`. Il conserve la même convention que les sorties de
méthodes : un tuple signifie plusieurs arguments, un struct dérivé signifie un
seul struct AllJoyn.

## Sessions et filtrage des émetteurs

Sans session, `with_session_id` n'est pas appelé et les signaux sont recherchés
sans identifiant de session. Pour un service qui émet dans une session, utilise
l'identifiant retourné par `join_session` :

```rust
let session_id = bus.join_session(&service_unique_name, session_port).await?;
let client = GreeterClient::new(&bus)
    .with_destination(&service_unique_name)
    .with_session_id(session_id)
    .with_signal_sender(&service_unique_name);

let mut signals = client.greeted().await?;
```

Par défaut, le client ne filtre pas l'émetteur : il accepte tout message dont le
chemin, l'interface et le membre correspondent. C'est pratique lorsque le nom
unique du service n'est pas encore connu. Si plusieurs services exposent le même
signal, ajoute `with_signal_sender` avec leur nom unique. Le nom bien connu
fonctionne pour les appels de méthode, mais le nom unique est plus fiable pour
filtrer les signaux.

## Exemple exécutable

L'exemple [`macro_client.rs`](../examples/macro_client.rs) appelle le service de
[`macro_service.rs`](../examples/macro_service.rs) et attend son signal
`StatusChanged`. Il démarre aussi `find_advertised_name` et surveille
`LostAdvertisedName` : si le service disparaît, le client affiche
`Service perdu: ...` et s'arrête sans attendre la fin du délai.

```sh
# Terminal 1
cargo run --example macro_service -- 127.0.0.1:9955

# Terminal 2
cargo run --example macro_client -- 127.0.0.1:9955
```

## Tests

Les tests unitaires de [`tests/client_macros.rs`](../tests/client_macros.rs)
utilisent un flux duplex et vérifient les appels, les sorties multiples, les
structs dérivés, les erreurs distantes, les sessions et les signaux typés.

Le test d'intégration opt-in
[`tests/client_macros_live.rs`](../tests/client_macros_live.rs) nécessite un
routeur AllJoyn sur `127.0.0.1:9955` :

```sh
cargo test --test client_macros_live -- --ignored
```

## Limites actuelles

- L'introspection typée via `alljoyn-introspection` n'est pas encore reliée aux
  clients.
- Les options de délai par appel ne sont pas générées ; utilise
  `tokio::time::timeout`.
- Les clients ne prennent pas en charge les paramètres génériques ni les structs
  avec des champs applicatifs. Le struct client reste un proxy sans état.
- Les signaux ciblés par session utilisent `with_session_id`; les signaux
  sessionless utilisent l'absence de session, comme `subscribe_signal`.
