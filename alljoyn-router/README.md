# alljoyn-router

Routeur AllJoyn développé incrémentalement en Rust pur sur Tokio : il accepte
les connexions TCP de clients (le client `alljoyn` de ce dépôt, ou tout client
AllJoyn compatible) et relaie leurs messages.

Le crate fournit une **librairie** (`alljoyn_router::Router`) et un **binaire
daemon** (`alljoyn-router`), tous deux construits sur la même API.

## Utilisation

### Daemon

```sh
cargo run -p alljoyn-router -- 127.0.0.1:9955
```

L'adresse d'écoute est facultative ; par défaut le daemon écoute sur
`127.0.0.1:9955` (le port attendu par les exemples et la console du dépôt).

### Librairie

```rust
use alljoyn_router::Router;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), alljoyn_router::RouterError> {
    let router = Router::bind("127.0.0.1:9955").await?;
    println!("écoute sur {}", router.local_addr()?);
    router.run().await?;
    Ok(())
}
```

`Router::subscribe()` expose les événements de cycle de vie des connexions
(`RouterEvent::ClientConnected`, `ClientDisconnected`, `ConnectionError`).

Le crate est réexporté par `alljoyn` (`alljoyn::Router`), ce qui permet aux
tests et exemples d'utiliser le routeur embarqué sans dépendance supplémentaire.

## Fonctionnalités (état actuel)

- **Connexion** : authentification TCP `ANONYMOUS`, échange `Hello`
  (`org.freedesktop.DBus.Hello` et `BusHello` bus-à-bus reconnu), attribution
  de noms uniques `:{guid}.xxxxxxxx.N`.
- **Noms well-known** : `RequestName`/`ReleaseName` avec la sémantique D-Bus
  (flags `AllowReplacement`, `ReplaceExisting`, `DoNotQueue`, files
  d'attente et promotion), `ListNames`, `NameHasOwner`, `GetNameOwner`.
- **Découverte** : `AdvertiseName`/`CancelAdvertiseName` et
  `FindAdvertisedName`/`CancelFindAdvertisedName` avec rejeu des annonces
  existantes, signaux `FoundAdvertisedName`/`LostAdvertisedName` (signature
  `sqs`) et nettoyage des annonces à la déconnexion.
- **Routage** : appels de méthodes, réponses, erreurs et signaux ciblés,
  routés par nom unique ou well-known ; destination inconnue → erreur
  `org.freedesktop.DBus.Error.ServiceUnknown`.
- **Match rules** : `AddMatch`/`RemoveMatch` sont évaluées (voir ci-dessous).
- **Signaux sessionless** : mise en cache et rejeu aux nouveaux abonnés.
- **Sessions** : `BindSessionPort`/`UnbindSessionPort`, `JoinSession` avec
  acceptation par l'hôte, `LeaveSession`, signaux `SessionJoined`/`SessionLost`
  et livraison des signaux de session aux membres (voir ci-dessous).
- **Présence et keepalive** : `org.alljoyn.Bus.Ping` (`su` → `u`) répond 1
  (joignable), 4 (nom inconnu) ou 6 (propriétaire déconnecté) d'après l'état
  des connexions ; l'interface standard `org.freedesktop.DBus.Peer`
  (`Ping`, `GetMachineId`) est aussi servie, ce qui permet au keepalive du
  client `alljoyn` de fonctionner.

## Match rules

`AddMatch` (`org.freedesktop.DBus`, signature `s`) prend une règle au format
D-Bus : paires `key='value'` séparées par des virgules. Les clés évaluées sont
`type`, `interface`, `member`, `sender` et `path` ; `sessionless='t'` demande
en plus le rejeu du cache. Les clés inconnues (par exemple `arg0='...'`) sont
acceptées mais ignorées ; une paire malformée rejette la règle avec
`org.freedesktop.DBus.Error.InvalidArgs`.

Sémantique de livraison des signaux :

- **Global broadcast** (flag `0x20`) : inondé à tous les autres clients,
  quelle que soit leur règle.
- **Sessionless** (flag `0x10`) : mis en cache, puis livré comme un global
  broadcast.
- **Signal non global** : livré uniquement aux clients dont au moins une règle
  correspond à chaque clé présente dans la règle (une clé absente accepte tout).
  Le champ `Sender` est renseigné par le routeur avant l'évaluation.

`RemoveMatch` retire une règle identique (même texte parsé) ; sinon le client
reçoit `org.freedesktop.DBus.Error.MatchRuleNotFound`. Les règles sont
supprimées à la déconnexion du client.

## Sessions

Le cycle complet des sessions hébergées est servi sur
`org.alljoyn.Bus` (`/org/alljoyn/Bus`) :

1. **`BindSessionPort` (`qa{sv}` → `uq`)** : le port demandé est réservé pour
   le client (port 0 = allocation automatique) ; l'option `multi` du
   dictionnaire d'options détermine si la session est multipoint. Conflit de
   port (même hôte) → disposition 2.
2. **`JoinSession` (`sqa{sv}` → `uua{sv}`)** : le routeur résout le nom de
   l'hôte, vérifie le port lié (et la règle multipoint), alloue un id de
   session, puis demande l'accord de l'hôte via un appel
   `org.alljoyn.Bus.Peer.Session.AcceptSession` (`qusa{sv}`) avec un délai de
   5 secondes. Refus ou silence → disposition 5 (`REJECTED`) ; hôte/port
   inconnu ou port non multipoint déjà occupé → disposition 2. Sinon le
   rejoignant reçoit `disposition=1` et l'id de session, et l'hôte reçoit le
   signal `SessionJoined` (`qus`) sur `/org/alljoyn/Bus/Peer`.
3. **Signaux de session** : un signal portant le champ `SessionId` est livré à
   tous les membres de la session (hôte + rejoignants), à l'exception de
   l'émetteur, sans évaluation des match rules. Un id de session inconnu est
   ignoré.
4. **`LeaveSession` (`u` → `u`)** : retire le membre ; une session non
   multipoint vidée de son rejoignant, ou abandonnée par son hôte, est
   détruite et les membres restants reçoivent
   `org.alljoyn.Bus.SessionLostWithReason` (`uu`) sur `/org/alljoyn/Bus`.
5. **Déconnexion** : les sessions hébergées par le client sont détruites (les
   rejoignants reçoivent `SessionLostWithReason`), ses ports sont libérés et
   il quitte les sessions qu'il avait rejointes.

Simplifications par rapport au routeur de référence : les options de session
sont retransmises à l'hôte mais non négociées (les options rejoignies sont
toujours vides), `SessionMemberAdded`/`SessionMemberRemoved` ne sont pas émis,
et le trafic de session reste le flux TCP du routeur (pas de canal dédié).

## Cache sessionless

Les signaux sessionless (annonces `About.Announce` notamment) sont conservés
dans une file FIFO de capacité 128 messages. Un `AddMatch` contenant
`sessionless='t'` rejoue immédiatement les entrées de cache qui correspondent
à la règle : un client qui souscrit après émission d'une annonce la reçoit
malgré tout. Limitations connues :

- pas d'éviction liée à la déconnexion de l'émetteur : une annonce périmée
  peut être rejouée (les clients vérifient la joignabilité, cf.
  [`docs/router.md`](../docs/router.md)) ;
- les serials des signaux rejoués conservent leur valeur d'origine ;
- les clés `argN` ne sont pas évaluées.

## Tests

```sh
cargo test -p alljoyn-router
```

Tests unitaires (`names`, `matches`, `sessions`) et tests d'intégration TCP
utilisant le client `alljoyn` : routage client à client, noms well-known,
découverte, match rules, rejeu sessionless et cycle complet des sessions
(bind, join accepté/refusé, signaux de session, leave, perte de session à la
déconnexion de l'hôte).

## Feuille de route

- Étape 5 : relais bus-à-bus (le `BusHello` est déjà reconnu).
- Authentification au-delà d'`ANONYMOUS`.
- Négociation des options de session et signaux
  `SessionMemberAdded`/`SessionMemberRemoved`.

## Licence

BSL-1.0 (voir [`LICENSE`](../LICENSE) à la racine du dépôt).
