# Guide pour les agents

## Objectif du dépôt

Ce workspace développe une réimplémentation incrémentale d'AllJoyn en Rust et
Tokio. La priorité est l'interopérabilité avec un routeur AllJoyn de référence,
avec un client asynchrone, un routeur MVP, des primitives de service et une API
déclarative de service. Les changements doivent préserver la compatibilité
protocolaire et rester couverts par des tests ciblés.

## Structure

- `alljoyn-wire/` : crate de base avec le framing des messages, les en-têtes,
  signatures et valeurs wire (`message`, `body`, `encoder`, `parser`) et les
  primitives d'authentification TCP (`auth`) ; réexporté par `alljoyn`.
  Tout code partagé de framing/encodage entre client et routeur va ici plutôt
  qu'en duplication.
- `alljoyn-router/` : routeur AllJoyn en développement incrémental (librairie
  et binaire daemon) ; le MVP déplacé depuis `src/router.rs` y sert de base,
  et il est réexporté par `alljoyn` pour compatibilité. Servi aujourd'hui :
  noms well-known (sémantique D-Bus complète avec files d'attente),
  découverte (`AdvertiseName`/`FindAdvertisedName` avec rejeu), match rules
  (`AddMatch`/`RemoveMatch` évaluées contre les signaux non globaux), cache
  sessionless (FIFO de 128 messages rejoué sur `AddMatch` avec
  `sessionless='t'`) et sessions hébergées (`BindSessionPort`/`JoinSession`
  avec `AcceptSession` côté hôte — délai 5 s —, `LeaveSession`, signaux
  `SessionJoined`/`SessionLostWithReason`, livraison des signaux de session
  aux membres via le champ `SessionId`). Modules : `lib.rs` (routage),
  `names.rs` (table de noms), `standard.rs` (services de bus),
  `matches.rs` (règles), `sessions.rs` (registre de sessions). Guide dédié :
  `docs/router.md` ; référence du crate : `alljoyn-router/README.md`.
- `src/bus.rs` : connexion Tokio, appels/réponses, découverte, annonces About,
  sessions, signaux, proxy, gestion des tâches réseau et erreurs distantes.
- `src/service.rs`, `src/service_value.rs` : enregistrement de services,
  introspection et conversions entre valeurs Rust et AllJoyn, y compris les
  structs, dictionnaires et variants.
- `alljoyn-macros/` : crate procédural `alljoyn-macros`, réexporté par `alljoyn`.
- `alljoyn-client-macros/` : crate procédural pour déclarer des clients typés
  (appels de méthodes et abonnements aux signaux), réexporté par `alljoyn`.
- `alljoyn-introspection/` : modèle typé et parseur XML indépendant pour les
  nœuds, interfaces, méthodes, signaux, propriétés, arguments et annotations.
- `examples/` : console cliente, découverte/introspection et exemples de
  services bas niveau ou déclaratifs. La logique de la console vit dans
  `examples/alljoyn_console/app.rs` (module `app`) ; l'exemple
  `standalone_console` la réutilise via `#[path = "../alljoyn_console/app.rs"]`
  pour embarquer le routeur dans le même processus.
- `docs/` : guides en français pour la console, les appels distants,
  l'introspection typée, les services bas niveau ou déclaratifs et les clients
  typés.
- `tests/router_live.rs` : tests d'intégration nécessitant un routeur réel sur
  `127.0.0.1:9955`.

## Repères d'implémentation

- Réutiliser `SignatureType`, `Value` et `encode_body` pour les signatures et
  corps de messages ; éviter d'ajouter un second chemin d'encodage.
- `BusAttachment` possède des tâches de lecture/écriture Tokio. Les appels
  entrants `org.freedesktop.DBus.Peer.Ping` sont répondus automatiquement dans
  le lecteur réseau : ne pas déplacer ce comportement dans un exemple ou le
  rendre dépendant d'un appel applicatif à `receive()`.
- Côté routeur, `org.freedesktop.DBus.Peer` (`Ping`, `GetMachineId`) est
  servie dans `alljoyn-router/src/standard.rs` ; le keepalive du client
  (`enable_keepalive`) s'appuie dessus, ne pas retirer ce endpoint.
- Les appels `call`/`call_method` peuvent être bornés avec leurs variantes
  `*_with_timeout`. Abandonner leur future ou annuler sa tâche retire aussi
  l'entrée de réponse en attente ; conserver cette annulation sûre.
- Le keepalive sortant est optionnel et désactivé par défaut ; un client peut
  l'activer avec `BusAttachment::enable_keepalive(Duration)`.
- Les annonces About peuvent être sessionless et rejouées. La console les
  associe au nom unique du service. Elle traite `LostAdvertisedName` et vérifie
  la joignabilité avant de lister ou rejoindre un service.
- Les macros de service constituent une première version : consulter
  `docs/service-macros.md` pour les types pris en charge et les restrictions
  avant d'étendre leur génération. Les tuples de retour représentent plusieurs
  arguments de sortie ; `AllJoynValue` représente un struct AllJoyn unique.
- Les noms des arguments d'introspection proviennent des identifiants Rust ou
  de `#[alljoyn_arg(name = "...")]` ; les sorties peuvent être nommées avec
  `out_names`.
- Les erreurs distantes conservent leur nom et leur texte d'origine. Les
  erreurs standard D-Bus et les erreurs AllJoyn connues sont classifiées sans
  perdre les détails reçus du pair.
- Les tests de `tests/router_live.rs` sont ignorés par défaut car ils nécessitent
  un routeur externe.
- Dans `alljoyn-router`, ne jamais maintenir un garde `Mutex` à travers un
  `lock().await` imbriqué sur une autre table dans la même expression : lier
  chaque garde à une variable locale, sinon deadlock.
- Le cache sessionless du routeur (capacité 128) n'a pas d'éviction à la
  déconnexion de l'émetteur : une annonce périmée peut être rejouée ; les
  clients vérifient la joignabilité. Les clés `argN` des match rules sont
  ignorées et les signaux rejoués gardent leur serial d'origine.
- Les sessions du routeur ne négocient pas les options (retransmises à l'hôte,
  options rejoignies vides) et n'émettent pas
  `SessionMemberAdded`/`SessionMemberRemoved`. Le champ `SessionId` a le code
  13 dans les en-têtes.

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

## Commits

Ne jamais créer de commit automatiquement, même après avoir terminé et vérifié
une modification. Attendre une demande explicite de l'utilisateur.

À la fin de chaque intervention qui laisse des changements non commités,
rappeler clairement dans la réponse finale que les modifications ne sont pas
committées, afin que l'utilisateur puisse demander le commit s'il le souhaite.

## Limites connues

- L'authentification TCP implémente actuellement le mécanisme `ANONYMOUS`.
- `ProxyObject::introspect` renvoie le XML brut ; le parseur orienté console
  utilise `alljoyn-introspection` pour le convertir en données typées.
- Les macros ne prennent pas encore en charge les signaux ciblés sur une
  session ni le dispatch concurrent/mutable ; voir leur guide pour les autres
  contraintes.
- La console vérifie les services séquentiellement avec `org.alljoyn.Bus.Ping`
  lorsqu'elle ne peut pas résoudre leur nom annoncé. Les réponses
  `UNKNOWN_NAME` et `UNREACHABLE` sont reconfirmées avant suppression, car un
  routeur peut les renvoyer transitoirement pendant la mise à jour de sa table
  de noms. `list` peut donc être retardée de quelques secondes par service
  incertain.
