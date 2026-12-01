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

Les arguments placés après l'adresse d'écoute sont les adresses de routeurs
pairs à rejoindre en relais bus-à-bus (voir plus bas) :

```sh
cargo run -p alljoyn-router -- 127.0.0.1:9956 127.0.0.1:9955
```

La découverte réseau des nœuds de routage pairs est activée par défaut (voir
[Découverte réseau](#découverte-réseau)) ; l'option `--no-discovery` la
désactive.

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

Pour relier deux routeurs, appeler `Router::connect_relay(address)` **avant**
`Router::run` (voir [Relais bus-à-bus](#relais-bus-à-bus)). Pour découvrir les
nœuds de routage du réseau local et joindre automatiquement leurs sessions,
appeler `Router::enable_discovery()` **avant** `Router::run` (voir
[Découverte réseau](#découverte-réseau)).

`Router::subscribe()` expose les événements de cycle de vie des connexions
(`RouterEvent::ClientConnected`, `ClientDisconnected`, `ConnectionError`).

### Traçage console

Le routeur trace sur stderr les erreurs, les événements et le flux de
messages. Le niveau se règle par les options du daemon (`-v`, `-vv`,
`--trace`), par la variable d'environnement `ALLJOYN_ROUTER_TRACE` (ou
`ALLJOYN_TRACE` : nom de niveau `error|warn|info|debug|trace` ou valeur
numérique `0-7`) ou par `Router::set_trace_level(alljoyn_router::TraceLevel::...)`.
Par défaut, seuls les incidents sont affichés (`warn`). Le détail est dans
[`docs/router.md`](../docs/router.md), section « Traçage console ».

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
- **Relais bus-à-bus** : un routeur de cette implémentation peut être relié
  à un autre nœud de routage AllJoyn (`Router::connect_relay`, ou arguments
  du daemon) — un autre routeur de cette implémentation ou un
  `alljoyn-daemon` de référence ; les clients de chaque côté découvrent les
  services de l'autre, leur adressent des appels et rejoignent leurs
  sessions (voir plus bas).
- **Découverte réseau** : avec le service de noms IP version 0 de la
  référence (`Router::enable_discovery`, activé par défaut dans le daemon),
  le routeur annonce ses noms et découvre les nœuds de routage pairs en
  multicast ; un `JoinSession` visant un nom annoncé uniquement par un pair
  établit automatiquement un lien de relais vers lui (voir plus bas).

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

## Relais bus-à-bus

Un routeur de cette implémentation peut être relié à un autre nœud de routage
AllJoyn par un **lien de relais** — un autre routeur de cette implémentation
ou un `alljoyn-daemon` de référence : les clients de chaque côté découvrent
les services de l'autre, leur adressent des appels et rejoignent leurs
sessions. Le protocole suit l'interface `org.alljoyn.Daemon` de
l'implémentation de référence (`AllJoynObj.cc`, chemin d'objet
`/org/alljoyn/Bus`) ; le détail complet et les écarts documentés figurent
dans [`docs/router.md`](../docs/router.md).

Côté daemon, les arguments placés après l'adresse d'écoute sont les adresses
des pairs à rejoindre ; côté librairie, appeler `Router::connect_relay`
**avant** `Router::run` (la valeur de retour est le nom de contrôleur du
pair) :

```rust
let router = Router::bind("127.0.0.1:9956").await?;
let link = router.connect_relay("127.0.0.1:9955").await?;
tokio::spawn(router.run());
```

Chaque lien est une paire de connexions en forme de client : le côté sortant
compose l'adresse du pair et négocie l'authentification `ANONYMOUS` puis un
`BusHello` ; le côté entrant est une connexion acceptée par le routeur pair
dont le hello est un `BusHello`. Le connecteur adopte le nom unique généré
par le routeur qui accepte (première valeur de la réponse `BusHello`), et le
côté acceptant identifie le lien par le nom de contrôleur du pair
`:{shortGuid}.1`. Les deux extrémités exécutent la même logique symétrique :

- **Vrais noms** : les noms uniques traversent le lien tels quels, sans
  renommage ni noms virtuels ; un nom distant est enregistré sur le lien qui
  l'a annoncé pour que le trafic qui le vise reparte sur ce lien.
- **Noms** : les changements de propriété de noms locaux (connexions,
  `RequestName`/`ReleaseName`, promotions) sont propagés en signaux
  `org.alljoyn.Daemon.NameChanged` ; à l'établissement d'un lien, chaque
  côté envoie un instantané `ExchangeNames` puis tire les noms courants du
  pair avec `ListNames`/`GetNameOwner`. Les noms importés sont signalés aux
  abonnés de la découverte avec le transport `0xffff`.
- **Match rules** : chaque `AddMatch`/`RemoveMatch` locale est dupliquée sur
  les liens ; les signaux correspondants du pair sont re-filtrés localement.
- **Sessions** : rejoindre une session de l'autre côté émet un appel
  `org.alljoyn.Daemon.AttachSessionWithNames` ; l'id de session est alloué
  par l'hôte après consultation `AcceptSession`, le rejoignant reflète la
  session localement et traduit l'id dans les deux sens. Un départ passe par
  le signal broadcast `DetachSession`, une fin de session par un
  `SessionLostWithReason` adressé au rejoignant distant.
- **Trafic** : appels, réponses, erreurs et signaux de session traversent le
  lien avec leurs vrais noms ; les signaux broadcast/sessionless sont filtrés
  (et mis en cache s'ils sont sessionless) côté destinataire.

Les signaux inondés ne repartent jamais sur un lien et les changements de
noms et de règles provoqués par un lien ne sont pas renvoyés à ce lien : le
maillage reste à **un saut** (un client ne voit pas les services d'un
troisième routeur à travers deux liens, et les sessions multi-sauts sont
refusées). Le délai de réponse du pair est de 5 secondes pour les requêtes
de noms et de 10 secondes pour `AttachSession`.

## Découverte réseau

`Router::enable_discovery()` (ou le défaut du daemon) démarre le service de
noms IP version 0 du daemon de référence : le routeur joint le groupe
multicast `224.0.0.113` (port UDP `9956`) et

- publie toutes les 5 s, et après chaque changement de noms locaux, les noms
  well-known advertisables de ses clients (TTL 30 s) ;
- répond aux questions `WhoHas` des pairs (émises par leur
  `FindAdvertisedName`, avec wildcards `*`/`?`) pour les noms qu'il annonce ;
- pose ses propres questions quand un client local appelle
  `FindAdvertisedName`, et alimente la table des pairs avec les annonces
  reçues (expiration après 30 s de silence, signaux `LostAdvertisedName`) ;
- établit automatiquement un lien de relais vers un pair découvert quand un
  client local joint une session hébergée par un nom que seul ce pair
  annonce, puis poursuit la jointure à travers le lien.

Les paquets marqués `U` (compatibilité des services de noms plus récents) sont
acceptés, ainsi que les paquets de version 1 du service de noms (endpoints
R4/U4/R6/U6 et transport mask), que les daemons de référence modernes émettent
sur le même port ; les réponses v1 sont normalisées vers leur endpoint TCP
IPv4. La version 2 mDNS du service de noms n'est pas encore implémentée et
constitue une limite connue. Un paquet d'une version supérieure est ignoré
avec une trace DEBUG contenant son dump hexadécimal. Le détail du fil de
paquets et des écarts est dans
[`docs/router.md`](../docs/router.md), section « Découverte réseau ».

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

Tests unitaires (`names`, `matches`, `sessions`, `relay`, `discovery`) et tests
d'intégration TCP utilisant le client `alljoyn` : routage client à client,
noms well-known, découverte, match rules, rejeu sessionless, cycle complet
des sessions (bind, join accepté/refusé, signaux de session, leave, perte de
session à la déconnexion de l'hôte) et relais bus-à-bus entre deux routeurs
(découverte, annonce, appel, session et perte de session de bout en bout ;
synchronisation des match rules avec annonce tardive). Le module `discovery`
couvre en plus la trame du service de noms (paquets marqués `U`, paquets de
version 1, versions inconnues, wildcards), la table des pairs et la
notification des abonnés à travers une vraie connexion TCP.

## Feuille de route

- Authentification au-delà d'`ANONYMOUS`.
- Négociation des options de session et signaux
  `SessionMemberAdded`/`SessionMemberRemoved`.
- Service de noms version 2 (mDNS sur le port 5353) pour l'interopérabilité
  avec les daemons de référence qui n'émettent qu'en version 2.

## Licence

BSL-1.0 (voir [`LICENSE`](../LICENSE) à la racine du dépôt).
