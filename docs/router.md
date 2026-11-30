# Le routeur AllJoyn (`alljoyn-router`)

Ce document décrit le routeur AllJoyn du dépôt : son rôle, son architecture,
les méthodes de bus qu'il sert déjà et ses limites actuelles. La référence
détaillée du crate se trouve dans [`alljoyn-router/README.md`](../alljoyn-router/README.md).

## Rôle et mise en route

Le routeur relie les clients AllJoyn entre eux : chaque client se connecte en
TCP, reçoit un nom unique, et le routeur relaie appels de méthodes, réponses,
erreurs et signaux. Il sert aussi lui-même les services de bus standard
(`org.freedesktop.DBus` et `org.alljoyn.Bus`).

Deux modes d'utilisation :

```sh
# Daemon autonome
cargo run -p alljoyn-router -- 127.0.0.1:9955
```

```rust
// Routeur embarqué (librairie), par exemple dans un test
let router = alljoyn::Router::bind("127.0.0.1:0").await?;
let address = router.local_addr()?;
tokio::spawn(router.run());
let bus = alljoyn::BusAttachment::new();
bus.connect_tcp(address).await?;
```

Le client `alljoyn` se connecte avec `BusAttachment::connect_tcp(address)` ;
par défaut les exemples et la console visent `127.0.0.1:9955`.

## Architecture

Le crate est découpé en modules :

| Module | Rôle |
| --- | --- |
| `lib.rs` | `Router` (écoute, acceptation), `serve_client` (auth + hello + boucles de lecture/écriture) et `route_message` (décision de routage) |
| `names.rs` | Table des noms well-known : propriétaires, flags de demande, files d'attente, annonces et abonnements de découverte |
| `standard.rs` | Réponses aux appels adressés aux services de bus du routeur, construction des signaux de découverte et gestion des sessions |
| `matches.rs` | Parsing des match rules D-Bus et évaluation contre les signaux |
| `sessions.rs` | Registre des sessions : ports liés, membres, ids de session |

L'état du routeur vit dans `RouterInner`, une structure partagée dont chaque
table est protégée par un `Mutex` Tokio :

- `clients` : nom unique → émetteur de messages sortants ;
- `names` : table des noms well-known (`names::NameTable`) ;
- `rules` : nom unique → match rules installées par ce client ;
- `sessionless_cache` : file FIFO des derniers signaux sessionless ;
- `sessions` : registre des sessions (`sessions::SessionTable`) ;
- `pending_accepts` : réponses `AcceptSession` en attente de l'hôte ;
- `routes` : correspondances serial → destination pour router les réponses.

Les serials des messages émis par le routeur proviennent d'un compteur
partagé (`forward_serial`) qui saute la valeur 0 : les clients rejettent les
messages de serial 0.

## Protocole de connexion

1. Le client ouvre une connexion TCP et négocie l'authentification
   `ANONYMOUS` (seul mécanisme servi pour l'instant).
2. Il envoie un `Hello` : soit un appel D-Bus
   (`org.freedesktop.DBus.Hello`, utilisé par `BusAttachment`), soit un
   `BusHello` bus-à-bus (GUID et version de protocole vérifiés, mais le relais
   bus-à-bus n'est pas encore implémenté).
3. Le routeur attribue un nom unique `:{préfixe-guid}.{N}`.

À la déconnexion, le routeur libère les noms détenus (en signalant
`LostAdvertisedName` aux observateurs), détruit les sessions hébergées (en
signalant `SessionLostWithReason` aux rejoignants), libère ses ports de
session, le retire des sessions qu'il avait rejointes, retire les routes et
supprime les match rules du client.

## Services de bus servis par le routeur

### `org.freedesktop.DBus`

| Méthode | Notes |
| --- | --- |
| `Hello` | Confirme l'attribution du nom unique |
| `RequestName` (`su`) | Sémantique D-Bus complète : `PrimaryOwner`, `AlreadyOwner`, `Exists`, `InQueue`, vol via `ReplaceExisting` + `AllowReplacement`, files d'attente |
| `ReleaseName` (`s`) | Promotion du suivant en file |
| `ListNames` (`as`) | Noms well-known + noms uniques + services du routeur |
| `NameHasOwner`, `GetNameOwner` | Résolution de noms |
| `AddMatch` / `RemoveMatch` (`s`) | Match rules évaluées (voir ci-dessous) |

L'interface standard `org.freedesktop.DBus.Peer` est également servie :
`Ping` répond par un retour vide et `GetMachineId` renvoie le GUID du
routeur. C'est l'appel émis par le keepalive du client `alljoyn`.

### `org.alljoyn.Bus` (sessions)

| Méthode | Notes |
| --- | --- |
| `BindSessionPort` (`qa{sv}` → `uq`) | Lie un port de session (0 = allocation) ; option `multi` = multipoint |
| `UnbindSessionPort` (`q` → `u`) | Libère le port |
| `JoinSession` (`sqa{sv}` → `uua{sv}`) | Résout l'hôte, vérifie le port, consulte l'hôte via `AcceptSession` (délai 5 s), alloue l'id de session |
| `LeaveSession` (`u` → `u`) | Retire le membre ; détruit la session si elle se vide ou si l'hôte part |

Le flux de jonction : le routeur envoie à l'hôte un appel
`org.alljoyn.Bus.Peer.Session.AcceptSession` (`qusa{sv}`) sur
`/org/alljoyn/Bus/Peer` ; l'hôte répond `b` (accepté/refusé). En cas
d'acceptation, le rejoignant reçoit `disposition=1` + id de session et l'hôte
reçoit le signal `SessionJoined` (`qus`). Refus/silence → disposition 5 ;
hôte/port inconnu, port non multipoint déjà occupé → disposition 2. Les
dispositions autres que 1 sont remontées au client sous
`BusError::JoinSessionFailed` / `BindSessionFailed`.

Un signal portant le champ `SessionId` (code 13) est livré à tous les membres
de la session sauf l'émetteur, sans évaluation des match rules ; un id
inconnu est ignoré. La fin d'une session est signalée aux membres restants
par `org.alljoyn.Bus.SessionLostWithReason` (`uu`) sur `/org/alljoyn/Bus`.

### `org.alljoyn.Bus`

| Méthode | Notes |
| --- | --- |
| `AdvertiseName` / `CancelAdvertiseName` (`sq`) | Annonce d'un nom possédé ; erreur `AccessDenied` sinon |
| `FindAdvertisedName` / `CancelFindAdvertisedName` (`s`) | Abonnement par préfixe, avec rejeu des annonces déjà connues |
| `Ping` (`su` → `u`) | Présence du nom : 1 = joignable, 4 = inconnu, 6 = propriétaire déconnecté ; le timeout est accepté mais ignoré (vérification d'état immédiate) |

Les signaux de découverte sont émis sur le chemin `/org/alljoyn/Bus`,
interface `org.alljoyn.Bus`, signature `sqs` (nom, transport, préfixe
correspondant).

## Match rules et livraison des signaux

`AddMatch` installe une règle au format D-Bus : paires `key='value'`
séparées par des virgules. Clés évaluées : `type`, `interface`, `member`,
`sender`, `path` et `sessionless`. Chaque clé présente dans la règle doit
correspondre au signal ; une clé absente accepte tout. Les clés inconnues
(`arg0='...'`, …) sont acceptées mais ignorées.

Livraison d'un signal selon ses flags :

- **global broadcast** (`0x20`) ou **sessionless** (`0x10`) : inondé à tous
  les autres clients ;
- **non global** : livré aux seuls clients dont une règle correspond. Le
  routeur renseigne `Sender` avant l'évaluation, ce qui permet de filtrer par
  émetteur.

`AddMatch` avec `sessionless='t'` rejoue immédiatement le cache sessionless ;
`RemoveMatch` retire une règle strictement identique ou échoue avec
`MatchRuleNotFound`. Un `RemoveMatch` pour une règle jamais ajoutée échoue de
la même façon.

## Cache sessionless

Le cache conserve les 128 derniers signaux sessionless (FIFO). C'est ce qui
permet à un client qui souscrit aux annonces About (`who_implements`) de
recevoir les annonces émises avant sa connexion, y compris après un
redémarrage du service qui les a émises. En contrepartie, une annonce périmée
peut être rejouée : l'émetteur n'est peut-être plus joignable. Les clients
(motif console) vérifient la présence avec `org.alljoyn.Bus.Ping` avant de
considérer un service comme présent.

## Limites actuelles

- Authentification TCP limitée à `ANONYMOUS`.
- Options de session retransmises à l'hôte mais non négociées (les options
  rejoignies sont toujours vides) ; `SessionMemberAdded`/`SessionMemberRemoved`
  ne sont pas émis ; pas de canal de trafic dédié par session.
- `org.alljoyn.Bus.Ping` ne vérifie que la présence du nom côté routeur : un
  client connecté mais qui ne répond pas au niveau applicatif est rapporté
  joignable.
- Relais bus-à-bus non implémenté (étape 5) ; le `BusHello` est reconnu mais
  n'ouvre pas de lien de relais.
- Clés `argN` des match rules ignorées ; les serials des signaux rejoués du
  cache gardent leur valeur d'origine.
- Le cache sessionless n'est pas purgé à la déconnexion de l'émetteur.

## Tests

Le module `tests` de `alljoyn-router/src/lib.rs` exécute des scénarios TCP de
bout en bout avec le client `alljoyn` : routage d'appels client à client,
demande/libération/file d'attente de noms, découverte et pertes d'annonces,
livraison par match rules, retrait de règle, rejeu sessionless, et cycle
complet des sessions (bind, join accepté/refusé, signaux de session dans les
deux sens, leave, `SessionLost` à la déconnexion de l'hôte). Les lancer avec :

```sh
cargo test -p alljoyn-router
```
