# rs-alljoyn

Une réimplémentation incrémentale du protocole [AllJoyn](https://allseenalliance.org/) en Rust pur, assistée par LLMs : client asynchrone, routeur MVP, primitives de service et API déclarative par macros.

Le projet repose sur [Tokio](https://tokio.rs) et vise en priorité l'interopérabilité avec un routeur AllJoyn de référence.

## Fonctionnalités

- **Framing des messages** : en-têtes, signatures et valeurs wire (`src/parser.rs`, `src/message.rs`, `src/body.rs`, `src/encoder.rs`), avec un unique chemin d'encodage (`SignatureType`, `Value`, `encode_body`).
- **Client asynchrone** (`src/bus.rs`) : connexion TCP, appels de méthodes (avec timeouts optionnels via `*_with_timeout`), découverte de noms annoncés, annonces About (y compris sessionless rejouées), sessions, signaux, proxy d'objets et gestion des erreurs distantes classifiées.
- **Routeur MVP** (`src/router.rs`) : un routeur local minimal, notamment utilisé pour les tests.
- **Services** (`src/service.rs`, `src/service_value.rs`) : enregistrement de services, introspection et conversions entre valeurs Rust et AllJoyn (structs, dictionnaires, variants).
- **Macros déclaratives** :
  - `alljoyn-macros` : déclarer des services (`#[alljoyn_service]`, `#[alljoyn_service_impl]`) avec méthodes et signaux.
  - `alljoyn-client-macros` : déclarer des clients typés (`#[alljoyn_client]`, `#[alljoyn_client_impl]`) pour les appels de méthodes et les abonnements aux signaux.
- **Introspection typée** (`alljoyn-introspection`) : parseur XML indépendant pour les nœuds, interfaces, méthodes, signaux, propriétés, arguments et annotations.

## Structure du dépôt

```
.
├── src/                    # client, routeur, encodage, services
├── alljoyn-macros/         # macros de service (réexportées par `alljoyn`)
├── alljoyn-client-macros/  # macros de client typé (réexportées par `alljoyn`)
├── alljoyn-introspection/  # modèle typé + parseur XML d'introspection
├── examples/               # console, découverte, services bas niveau et déclaratifs
├── docs/                   # guides détaillés (en français)
└── tests/                  # tests unitaires et tests d'intégration opt-in
```

## Démarrage

### Prérequis

- [Rust](https://rustup.rs/) (édition 2021)
- Un routeur AllJoyn de référence, par défaut sur `127.0.0.1:9955`

### Ajouter la dépendance

```toml
[dependencies]
alljoyn = { git = "https://github.com/Julien-Blanc-tgcm/rs-alljoyn" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

### Exemple : service déclaratif

```rust
use alljoyn::{alljoyn_service, alljoyn_service_impl, BusAttachment, MessageType};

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
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bus = BusAttachment::new();
    bus.connect_tcp("127.0.0.1:9955").await?;
    let service = Greeter;
    let mut registration = service.register_alljoyn(&bus).await?;

    loop {
        let message = bus.receive().await?;
        if message.message_type == MessageType::MethodCall {
            service.dispatch_alljoyn(&bus, &message).await?;
        }
    }
}
```

Le port de session, le nom de bus et l'annonce About sont gérés par la macro ;
les messages entrants sont lus avec `bus.receive()` puis transmis à
`dispatch_alljoyn`. Voir `examples/macro_service.rs` pour un exemple complet
avec sessions, structs, variants et signaux.

### Exemples fournis

```sh
cargo run --example alljoyn_console -- 127.0.0.1:9955
cargo run --example discover_and_introspect -- 127.0.0.1:9955
cargo run --example discover_services -- 127.0.0.1:9955
cargo run --example expose_service -- 127.0.0.1:9955
cargo run --example macro_client -- 127.0.0.1:9955
cargo run --example macro_service -- 127.0.0.1:9955
```

- `alljoyn_console` : console interactive qui découvre les services publiant
  `About.Announce`, rejoint leur session, lit leurs interfaces par introspection
  et permet d'appeler leurs méthodes.
- `discover_and_introspect` : découverte de services et introspection typée.
- `expose_service` : service bas niveau (port de session, nom de bus, annonce
  About, distribution manuelle des appels).
- `macro_service` / `macro_client` : service et client déclaratifs typés.

## Documentation

Les guides détaillés (en français) sont dans [`docs/`](docs/) :

| Guide | Contenu |
| --- | --- |
| [`console-client.md`](docs/console-client.md) | Console interactive AllJoyn |
| [`remote-method-calls.md`](docs/remote-method-calls.md) | Découverte, sessions et appels de méthodes distantes |
| [`introspection.md`](docs/introspection.md) | Données d'introspection typées |
| [`expose-service.md`](docs/expose-service.md) | Exposer un service avec les primitives bas niveau |
| [`service-macros.md`](docs/service-macros.md) | Services déclaratifs (types pris en charge et restrictions) |
| [`client-macros.md`](docs/client-macros.md) | Clients typés déclaratifs |

## Tests

```sh
cargo fmt --all
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

Les tests d'intégration de `tests/router_live.rs` et `tests/client_macros_live.rs`
sont ignorés par défaut : ils nécessitent un routeur AllJoyn de référence actif
sur `127.0.0.1:9955`. Pour les lancer :

```sh
cargo test --test router_live -- --ignored
```

## État du projet

Implémentation incrémentale, en cours de développement :

- L'authentification TCP implémente actuellement le mécanisme `ANONYMOUS`.
- `ProxyObject::introspect` renvoie le XML brut ; utiliser `alljoyn-introspection`
  pour l'obtenir en données typées.
- Les macros de service ne prennent pas encore en charge les signaux ciblés sur
  une session ni le dispatch concurrent/mutable ; voir
  [`docs/service-macros.md`](docs/service-macros.md) pour les restrictions.
- Le keepalive est optionnel et désactivé par défaut
  (`BusAttachment::enable_keepalive(Duration)`).

## Licence

Apache-2.0 (déclarée dans `Cargo.toml`).
