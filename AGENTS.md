# Guide pour les agents

## Objectif du dépôt

Ce workspace développe une réimplémentation incrémentale d'AllJoyn en Rust et
Tokio. La priorité est l'interopérabilité avec un routeur AllJoyn de référence,
avec un client, un routeur MVP, des primitives de service et une API déclarative
de service. Les changements doivent préserver la compatibilité protocolaire et
rester couverts par des tests ciblés.

## Structure

- `src/parser.rs`, `src/message.rs`, `src/body.rs` et `src/encoder.rs` :
  framing des messages, en-têtes, signatures et valeurs wire.
- `src/bus.rs` : connexion Tokio, appels/réponses, découverte, annonces About,
  sessions, signaux, proxy et gestion des tâches réseau.
- `src/router.rs` : routeur MVP utilisé notamment pour les tests locaux.
- `src/service.rs`, `src/service_value.rs` : enregistrement de services,
  introspection et conversions entre valeurs Rust et AllJoyn.
- `alljoyn-macros/` : crate procédural `alljoyn-macros`, réexporté par `alljoyn`.
- `examples/` : console cliente, découverte/introspection et exemples de
  services bas niveau ou déclaratifs.
- `docs/` : guides d'utilisation en français.
- `tests/router_live.rs` : tests d'intégration nécessitant un routeur réel sur
  `127.0.0.1:9955`.

## Repères d'implémentation

- Réutiliser `SignatureType`, `Value` et `encode_body` pour les signatures et
  corps de messages ; éviter d'ajouter un second chemin d'encodage.
- `BusAttachment` possède des tâches de lecture/écriture Tokio. Les appels
  entrants `org.freedesktop.DBus.Peer.Ping` sont répondus automatiquement dans
  le lecteur réseau : ne pas déplacer ce comportement dans un exemple ou le
  rendre dépendant d'un appel applicatif à `receive()`.
- Le keepalive sortant est optionnel et désactivé par défaut ; un client peut
  l'activer avec `BusAttachment::enable_keepalive(Duration)`.
- Les annonces About peuvent être sessionless et rejouées. La console les
  affiche dès réception ; la jonction confirme ensuite que le service est
  joignable.
- Les macros de service constituent une première version : consulter
  `docs/service-macros.md` pour la syntaxe et les types pris en charge avant
  d'étendre leur génération.
- Les tests de `tests/router_live.rs` sont ignorés par défaut car ils nécessitent
  un routeur externe.

## Vérifications

Après une modification Rust, exécuter :

```sh
cargo fmt --all
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

Avec un routeur AllJoyn de référence actif sur `127.0.0.1:9955`, lancer aussi
les tests d'intégration opt-in :

```sh
cargo test --test router_live -- --ignored
```

Exemples utiles :

```sh
cargo run --example alljoyn_console -- 127.0.0.1:9955
cargo run --example discover_and_introspect -- 127.0.0.1:9955
cargo run --example macro_service -- 127.0.0.1:9955
```

## Limites connues

- L'authentification TCP implémente actuellement le mécanisme `ANONYMOUS`.
- `ProxyObject::introspect` renvoie le XML brut ; le parseur orienté console
  n'est pas encore une API générale d'introspection typée.
- Les macros de service couvrent les types décrits dans leur guide ; les
  dictionnaires, variants et structs Rust composés restent à étendre.
