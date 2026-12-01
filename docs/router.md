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

## Traçage console

Le routeur écrit ses traces sur stderr, préfixées par le temps écoulé et le
niveau (`[alljoyn-router +1.234s INFO]`). Le niveau se règle de trois façons,
de la moins à la plus prioritaire :

1. Par défaut, `warn` : seuls les incidents sont affichés (connexions
   rompues, messages non routables, rejets de session).
2. La variable d'environnement `ALLJOYN_ROUTER_TRACE` (ou `ALLJOYN_TRACE`,
   lue par [`Router::bind`]) accepte un nom de niveau (`error`, `warn`,
   `info`, `debug`, `trace`) ou une valeur numérique `0-7` façon verbosité
   du daemon de référence (`7` = tout tracer).
3. Les options du daemon : `-v`/`--verbose` (info), `-vv`/`--debug`
   (décisions de routage) et `--trace` (chaque message).

Sémantique des niveaux :

- `error` : échecs de handshake, connexions rompues, messages jetés ;
- `warn` : messages sans route, rejets de session, anomalies de relais ;
- `info` : événements de cycle de vie (connexions, liens relais, sessions,
  noms) ;
- `debug` : décisions de routage, synchronisation relais, match rules ;
- `trace` : chaque message reçu, transféré ou traduit.

Depuis la librairie, `Router::set_trace_level(level)` règle le niveau
(`alljoyn_router::TraceLevel`).

## Architecture

Le crate est découpé en modules :

| Module | Rôle |
| --- | --- |
| `lib.rs` | `Router` (écoute, acceptation), `serve_client` (auth + hello + boucles de lecture/écriture) et `route_message` (décision de routage) |
| `names.rs` | Table des noms well-known : propriétaires, flags de demande, files d'attente, annonces et abonnements de découverte |
| `standard.rs` | Réponses aux appels adressés aux services de bus du routeur, construction des signaux de découverte et gestion des sessions |
| `matches.rs` | Parsing des match rules D-Bus et évaluation contre les signaux |
| `sessions.rs` | Registre des sessions : ports liés, membres, ids de session |
| `relay.rs` | Relais bus-à-bus : liens vers les nœuds de routage pairs (routeurs de cette implémentation ou `alljoyn-daemon`), interface `org.alljoyn.Daemon`, synchronisation des noms et des match rules, sessions distantes (voir ci-dessous) |
| `discovery.rs` | Service de noms IP version 0 de la référence : annonces et questions multicast, table des pairs découverts, établissement automatique des liens de relais vers les sessions distantes (voir ci-dessous) |

L'état du routeur vit dans `RouterInner`, une structure partagée dont chaque
table est protégée par un `Mutex` Tokio :

- `clients` : nom unique → émetteur de messages sortants ;
- `names` : table des noms well-known (`names::NameTable`) ;
- `rules` : nom unique → match rules installées par ce client ;
- `sessionless_cache` : file FIFO des derniers signaux sessionless ;
- `sessions` : registre des sessions (`sessions::SessionTable`) ;
- `pending_accepts` : réponses `AcceptSession` en attente de l'hôte ;
- `routes` : correspondances serial → destination pour router les réponses ;
- `relays` : table des liens de relais (`relay::RelayTable`) ;
- `remote_sessions` : correspondances entre ids de sessions locaux et distants
  (`relay::RemoteSessions`) ;
- `pending_relay_replies` : réponses de requêtes relayées (`ListNames`,
  `GetNameOwner`, `AttachSession`) en attente du pair ;
- `sync_events` : diffusion des changements de match rules et de propriété de
  noms à dupliquer sur chaque lien.

Les serials des messages émis par le routeur proviennent d'un compteur
partagé (`forward_serial`) qui saute la valeur 0 : les clients rejettent les
messages de serial 0.

## Protocole de connexion

1. Le client ouvre une connexion TCP et négocie l'authentification
   `ANONYMOUS` (seul mécanisme servi pour l'instant).
2. Il envoie un `Hello` : soit un appel D-Bus
   (`org.freedesktop.DBus.Hello`, utilisé par `BusAttachment`), soit un
   `BusHello` bus-à-bus (GUID et version de protocole vérifiés) qui transforme
   la connexion en lien de relais (voir ci-dessous).
3. Le routeur attribue un nom unique `:{préfixe-guid}.{N}` ; le contrôleur du
   routeur lui-même est `:{préfixe-guid}.1` et les clients (liens de relais
   compris) commencent à `.{2}`. Un lien de relais entrant est de plus
   identifié par le nom de contrôleur du pair `:{shortGuid du pair}.1` (voir
   ci-dessous).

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
| `FindAdvertisedName` / `CancelFindAdvertisedName` (`s`) | Abonnement par motif : la chaîne reçue est complétée par le wildcard du service de noms (`""` découvre tout, `org.example` découvre tout ce qui commence par `org.example`) puis stockée ainsi, comme `AllJoynObj::FindAdvertisedName` ; les annonces déjà connues sont rejouées à l'abonnement |
| `Ping` (`su` → `u`) | Présence du nom : 1 = joignable, 4 = inconnu, 6 = propriétaire déconnecté ; le timeout est accepté mais ignoré (vérification d'état immédiate) |

Les signaux de découverte sont émis sur le chemin `/org/alljoyn/Bus`,
interface `org.alljoyn.Bus`, signature `sqs` (nom, transport, préfixe
correspondant). Le troisième argument est la chaîne de recherche brute du
client, sans l'astérisque final : le routeur stocke le motif complet
(`org.example*`) en interne mais le coupe à son dernier `*` avant l'émission,
comme `AllJoynObj::SendFoundAdvertisedName`, pour qu'un abonné `find("")`
reçoive une chaîne vide et qu'un client filtrant sur le préfixe demandé voie
passer les événements.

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

## Relais bus-à-bus

Un routeur de cette implémentation peut être relié à un autre nœud de routage
AllJoyn — un autre routeur de cette implémentation **ou un `alljoyn-daemon`
de référence** — par un **lien de relais** : les clients de chaque côté
découvrent les services de l'autre, leur adressent des appels et rejoignent
leurs sessions. Le protocole suit l'interface `org.alljoyn.Daemon` de
l'implémentation de référence (`AllJoynObj.cc`), servie sur le chemin
d'objet `/org/alljoyn/Bus`.

Mise en route :

```sh
# Routeur A, aucun lien
cargo run -p alljoyn-router -- 127.0.0.1:9955

# Routeur B, relié à A (les arguments après l'adresse d'écoute
# sont les adresses des nœuds de routage à rejoindre)
cargo run -p alljoyn-router -- 127.0.0.1:9956 127.0.0.1:9955
```

```rust
// Librairie : établir les liens avant router.run().await.
// connect_relay retourne le nom de contrôleur du pair.
let router = Router::bind("127.0.0.1:9956").await?;
let link = router.connect_relay("127.0.0.1:9955").await?;
tokio::spawn(router.run());
```

Chaque lien est une paire de connexions en forme de client : le côté sortant
(`connect_relay`) compose l'adresse du pair, négocie l'authentification
`ANONYMOUS` puis un `BusHello` (`su` : GUID et version de protocole) ; le
côté entrant est une connexion acceptée par le routeur dont le hello est un
`BusHello`. Conformément à la référence, la première valeur de la réponse
`BusHello` (`ssu`) est un nom unique fraîchement généré par le routeur qui
accepte, que le connecteur adopte comme nom local du lien ; le côté acceptant
identifie le lien par le **nom de contrôleur** du pair `:{shortGuid}.1` — 8
caractères dérivés des 8 premiers octets du GUID masqués par `0x3F`
(`GUID.cc::ToShortString`). Un routeur se connectant à lui-même (même GUID)
est refusé des deux côtés. Les deux extrémités exécutent ensuite la même
logique symétrique (`relay::run_reader` / `relay::link_writer`) :

- **Vrais noms, sans renommage** : les noms uniques traversent le lien tels
  quels ; un nom distant est enregistré sur le lien qui l'a annoncé pour que
  les appels, réponses et signaux qui le visent repartent sur ce lien.
  Aucun nom virtuel n'est alloué, et les expéditeurs des messages injectés
  conservent leur vrai nom du bus.
- **Synchronisation des noms** : chaque changement de propriété de nom du bus
  local (connexion et déconnexion de clients, `RequestName`, `ReleaseName`
  et promotions de la file d'attente) est propagé aux pairs en signaux
  `org.alljoyn.Daemon.NameChanged` (`sss` : nom, ancien propriétaire, nouveau
  propriétaire), à l'exception des noms gérés par un lien de relais (le
  maillage reste à un saut). À l'établissement d'un lien, chaque côté envoie
  un instantané `org.alljoyn.Daemon.ExchangeNames` (`a(sas)` : nom d'endpoint
  et noms well-known possédés) puis importe la population de noms courante du
  pair avec `org.freedesktop.DBus.ListNames` et `GetNameOwner`. Les noms
  importés sont signalés aux abonnés locaux de la découverte avec le
  transport `0xffff` (`TRANSPORT_ANY`), car `NameChanged` ne transporte pas
  d'information de transport.
- **Synchronisation des match rules** : chaque `AddMatch`/`RemoveMatch`
  émise par un client local est dupliquée sur tous les liens (critères
  inchangés, sans traduction) via un canal interne de synchronisation
  (`sync_events`). Les signaux correspondants du pair traversent le lien puis
  sont re-filtrés localement par les règles installées. Un `ProbeReq` du pair
  reçoit un `ProbeAck`.
- **Sessions (`AttachSession`)** : rejoindre une session hébergée de l'autre
  côté émet un appel `org.alljoyn.Daemon.AttachSessionWithNames`
  (`qsssssa{sv}a(sas)` : port, rejoignant, créateur, destination, adresse
  bus-à-bus locale, adresse de transport, options, noms) ; le routeur hôte
  résout la destination, vérifie le port, consulte son hôte via
  `org.alljoyn.Bus.Peer.Session.AcceptSession`, puis répond (`uu`, `a{sv}` et
  `as` — code retour 1 (succès), 2 (échec) ou 5 (refusé), id de session
  **alloué par l'hôte**, options, membres — plus les noms pour la variante
  `WithNames`) et signale enfin `SessionJoined` à l'hôte, comme la référence
  (`RunAttach`). Le routeur rejoignant reflète la session localement (hôte =
  nom du lien) et traduit l'id de session dans les deux sens (champ
  `SessionId`, code 13) ; plusieurs clients locaux partageant la même session
  distante partagent le même reflet. Un départ est annoncé par le signal
  broadcast `org.alljoyn.Daemon.DetachSession` (`us`), une fin de session par
  un `SessionLostWithReason` adressé au rejoignant distant.
- **Trafic routé** : les appels, réponses et erreurs traversent le lien avec
  leurs vrais noms d'expéditeur et de destinataire ; les réponses aux
  requêtes internes du routeur sont appariées par (lien, serial de réponse)
  via `pending_relay_replies`, celles aux appels relayés de clients par la
  table `routes`. Les signaux de session arrivant d'un lien sont distribués
  aux membres locaux de la session correspondante ; les signaux
  broadcast/sessionless sont filtrés par les match rules locales (ou inondés
  s'ils sont broadcast global) puis mis en cache s'ils sont sessionless.

Prévention des boucles : les signaux inondés (broadcast global ou sessionless)
qui arrivent d'un lien ne repartent jamais sur un lien, et les changements de
noms et de règles provoqués par un lien ne sont pas renvoyés à ce lien (mais
sont transmis aux autres liens) : le maillage reste à **un saut**. Un routeur
peut être relié à plusieurs pairs, mais un client ne voit pas les services
d'un troisième routeur à travers deux liens.

### Écarts documentés par rapport à la référence

- La référence remplit ses tables de noms via son service de noms UDP et
  n'envoie `ExchangeNames` qu'aux liens pré-v12 ; cette implémentation envoie
  un instantané `ExchangeNames` à l'établissement de chaque lien et complète
  avec un tirage `ListNames`/`GetNameOwner`. La référence garde les noms
  découverts par le service de noms dans la carte interne de `AllJoynObj`, en
  dehors de la table des noms du bus ; ici, les noms découverts sont importés
  dans la table des noms avec le nom de contrôleur du pair comme propriétaire,
  ce qui les rend résolubles par `GetNameOwner` et routables dès que le lien
  existe (cf. la section découverte).
- Les sessions à plusieurs sauts sont refusées : une requête `AttachSession`
  dont l'hôte résout vers un nom géré par un autre lien reçoit le code 2.
- `GetSessionInfo` répond une liste de membres vide.
- `ProbeReq` n'est acquitté que par un `ProbeAck` (les noms ne sont pas
  re-annoncés à la demande).
- Authentification TCP limitée à `ANONYMOUS`.

## Découverte réseau (service de noms IP version 0)

La découverte des nœuds de routage pairs reproduit la version 0 du service de
noms IP du daemon de référence (`NameServiceUdp`), activée par défaut dans le
daemon (`--no-discovery` pour la désactiver) et depuis la librairie par
`Router::enable_discovery()` avant `Router::run`.

### Fil de paquets

- Le routeur joint le groupe multicast `224.0.0.113` sur le port UDP `9956`,
  avec réutilisation d'adresse pour coexister avec d'autres daemons sur la
  même machine.
- **Annonces** (`IsAt`, TTL 120 s, comme `DEFAULT_DURATION` de la
  référence) : toutes les 5 s et après chaque
  changement de noms locaux, le routeur publie les noms well-known
  advertisables de ses clients (hors les services de bus du routeur lui-même
  — `org.freedesktop.DBus`, `org.alljoyn.Bus`, `org.alljoyn.Daemon` — hors
  noms importés du relais ou de la découverte et hors noms partageant son
  préfixe de GUID). Les services des périphériques sous `org.alljoyn.`
  (About, Config, ...) sont annoncés et importés normalement, comme dans la
  référence. L'adresse du pair est déduite de la source du datagramme, ou du
  champ IPv4 optionnel du paquet.
- **Questions** (`WhoHas`) : un `FindAdvertisedName` local déclenche une rafale
  de 3 questions espacées d'1 s, avec wildcards `*` et `?` selon la sémantique
  de la référence ; les pairs répondent directement aux noms qu'ils
  annoncent.
- Les paquets marqués `U` (émissions de compatibilité des services de noms
  plus récents) sont acceptés en réception, ainsi que les paquets de version
  1 (endpoints R4/U4/R6/U6 et transport mask), que les daemons de référence
  modernes émettent sur le même port en plus du v0 marqué `U` ; les réponses
  v1 sont normalisées vers leur endpoint TCP IPv4 (transport mask `TCP`, pas
  de repli sur l'adresse source, comme dans `HandleProtocolAnswer` de la
  référence). Un paquet d'une version supérieure est ignoré avec une trace
  DEBUG contenant le dump hexadécimal du datagramme. Voir la documentation
  du module `discovery.rs` pour les détails de trame.

### Table des pairs et jointure de sessions

Les noms reçus alimentent la table des pairs (GUID, adresse TCP annoncée,
noms), avec expiration après 120 s de silence (balayage toutes les 5 s) et
signaux `LostAdvertisedName` aux abonnés locaux. Ce délai reproduit la
durée de vie `DEFAULT_DURATION` de la référence, dont les daemons
retransmettent leurs annonces toutes les `RETRANSMIT_TIME` (~40 s) : un
délai plus court expirerait un pair sain entre deux annonces, ce qui se
voyait comme des cycles `LostAdvertisedName`/`FoundAdvertisedName` fictifs
côté console. Comme la référence (`QUESTION_TIME` = `DEFAULT_DURATION / 4`,
`QUESTION_MODULUS` = 10), un pair silencieux depuis plus de 30 s est
ressonné par une question `WhoHas` unicast (au maximum une toutes les 10 s)
avant d'être déclaré perdu : sa réponse rafraîchit son entrée.

Chaque nom découvert est aussi importé dans la table des noms du bus, avec le
**nom de contrôleur** du pair (`:{shortGuid}.1`) comme propriétaire — le même
identifiant qu'un lien de relais vers ce pair utilise. Les noms ainsi exposés
sont visibles localement : `FindAdvertisedName` les rejoue et les signale aux
abonnés (transport TCP), `GetNameOwner` répond avec le nom de contrôleur du
pair (comme la référence répond avec le nom du nœud distant une fois son
format connu), et un routage vers l'un de ces noms résout vers le lien une
fois celui-ci établi. Les noms déjà possédés localement ne sont jamais volés
(par premier arrivant, premier servi) et les noms des nœuds des deux
implémentations partageant un préfixe de GUID sont ignorés. À l'expiration du
pair, ses noms importés sont retirés avec les signaux `LostAdvertisedName`
correspondants.

Quand un client joint une session hébergée par un nom que seul un pair
découvert annonce, le routeur diale automatiquement l'adresse annoncée,
établit le lien de relais (même négociation qu'un lien statique) puis poursuit
la jointure à travers le lien, comme le fait le thread
`JoinSessionThread::RunJoin` de la référence avec les adresses rapportées par
son service de noms.

### Liens établis par intérêt

La jointure de session n'est pas le seul motif d'établir un lien : dès qu'un
client local manifeste de l'intérêt pour le trafic distant — une match rule
active (`AddMatch`, ce qui couvre `who_implements` et les annonces About) ou
un abonnement de découverte actif (`FindAdvertisedName`) — le routeur diale
un lien de relais vers chaque pair découvert. C'est la condition nécessaire
pour que la diffusion des signaux sessionless de la référence
(`SessionlessObj::SendMatchingThroughEndpoint`) fasse transiter les
annonces About des périphériques d'un réseau vers les clients de l'autre :
sans lien, aucune règle ne peut être synchronisée au pair et aucun `Announce`
ne peut franchir la frontière.

Les tentatives sont limitées : un pair déjà lié est ignoré (la table des
liens fait foi) et un pair injoignable n'est pas redialé avant 60 s, afin de
ne pas marteler un nœud qui refuse les liens (par exemple un périphérique
non-routeur). Chaque tentative trace `connecting to routing node <guid> at
<adresse> for local interest` en INFO, et l'issue du dial est tracée en INFO
(succès) ou WARN (échec). Sans découverte activée, ce mécanisme est
inactif : le routeur reste un concentrateur purement local.

### Écarts par rapport à la version 0 de la référence

- Les sondes de maintien (`QUESTION_TIME`) sont reproduites sous forme de
  questions `WhoHas` unicast, mais pas la déduplication des réponses de la
  référence : les annonces périodiques et l'expiration par TTL tiennent le
  rôle complémentaire.

## Découverte réseau (service de noms IP version 2, mDNS)

La version 2 du service de noms du daemon de référence
(`IpNameServiceImpl` avec `TRANSMIT_V2`) est également implémentée, dans le
module `alljoyn-router/src/mdns.rs`. Elle est activée par défaut en même
temps que la version 0 ; `Router::enable_discovery_with(DiscoveryProtocols)`
dans la librairie, et les options `--no-v0` / `--no-v2` du daemon, permettent
de n'activer qu'une seule des deux versions, par exemple pour tester la v2
seule :

```sh
# Daemon parlant uniquement la version 2 (mDNS)
cargo run -p alljoyn-router -- --no-v0 127.0.0.1:9955
```

### Fil de paquets

Le format DNS lui-même (en-tête de 12 octets, noms de domaine avec
compression, enregistrements de ressources) est décodé par le crate
`hickory-proto` ; le module ne définit que la disposition des enregistrements
spécifiques à AllJoyn, identique à la référence :

- Le routeur joint le groupe multicast mDNS `224.0.0.251` sur le port UDP
  `5353` (réutilisation d'adresse et de port pour coexister avec d'autres
  daemons et le résolveur mDNS du système).
- **Annonce** (réponse mDNS, TTL d'enregistrement 120 s comme
  `DEFAULT_DURATION`) : PTR `_alljoyn._tcp.local.` →
  `<guid>._alljoyn._tcp.local.` et SRV de ce nom d'instance (port = port TCP
  du bus) en section *answers* ; A de `<guid>.local.` (obligatoire : la
  référence ignore une réponse sans adresse IPv4), TXT
  `advertise.<guid>.local.` (groupes de transport `t_<i>=<masque hexa>`
  suivis des `n_<i>=<nom>`, clés répétées suffixées `_n`) et TXT
  `sender-info.<guid>.local.` (`txtvers=0`, `pv=2`, `ajpv=12`, `sid=<id>`)
  en section *additionals*.
- **Recherche** (`Query`, l'équivalent mDNS d'un `WhoHas`) : question PTR
  pour `_alljoyn._tcp.local.` ; TXT `search.<guid>.local.` portant les
  critères (`n_<i>=<motif>`, avec wildcard comme en v0) et TXT
  `sender-info.<guid>.local.` annonçant `ipv4=<adresse>` et
  `upcv4=<port>`, l'endpoint unicast où le chercheur attend les réponses.
- **Annonces périodiques** toutes les 40 s (les deux tiers du TTL, cadence
  de `RetransmitHandler`) et à chaque changement de noms ; une annonce dont
  les enregistrements portent un TTL de 0 retire les noms (départ du pair).
- **Réponse à une recherche** : le routeur qui annonce un nom correspondant
  aux critères répond avec une annonce (filtre `WildcardMatch` de la
  référence), en unicast vers `ipv4:upcv4` du chercheur quand il l'a
  annoncé, en multicast sinon.
- **Réception d'une annonce** : la référence exige PTR + SRV +
  `sender-info` (GUID = 32 premiers caractères après `sender-info.`) et l'A
  record pour l'adresse du bus ; les noms viennent des TXT `advertise.*`
  dont le groupe de transport contient TCP. Les annonces alimentent la même
  table des pairs que la version 0 (TTL 120 s, imports, liens par intérêt,
  signaux `FoundAdvertisedName`/`LostAdvertisedName`), de sorte que le reste
  du routeur ne fait pas la différence entre les deux versions.
- L'adresse source annoncée (A record et champ `ipv4` du sender-info) est
  déterminée en connectant une socket UDP jetable au groupe multicast et en
  lisant l'adresse locale résultante, comme la référence.

### Écarts par rapport à la version 2 de la référence

- Pas de déduplication des rafales par `(guid, endpoint, sid)` : la table
  des pairs ignore déjà les noms redondants et l'expiration par TTL tient
  le rôle complémentaire.
- Pas d'IPv6 (pas d'enregistrement AAAA), pas de transport UDP, pas de
  `ping.*` TXT ni de `wkns` ; les réponses partent en unicast vers la source
  du `Query` quand le chercheur n'a pas annoncé `ipv4:upcv4`.
- Le maintien de lien des pairs silencieux (probing `QUESTION_TIME`) reste
  assuré par les questions `WhoHas` de la version 0 ; en mode v2 seul, ce
  sont les annonces périodiques (40 s) qui rafraîchissent les pairs, avec la
  même expiration à 120 s.

## Limites actuelles

- Authentification TCP limitée à `ANONYMOUS`.
- Options de session retransmises à l'hôte mais non négociées (les options
  rejoignies sont toujours vides) ; `SessionMemberAdded`/`SessionMemberRemoved`
  ne sont pas émis ; pas de canal de trafic dédié par session.
- `org.alljoyn.Bus.Ping` ne vérifie que la présence du nom côté routeur : un
  client connecté mais qui ne répond pas au niveau applicatif est rapporté
  joignable.
- Relais bus-à-bus limité à un saut : les annonces, les inondations de
  signaux, les règles dupliquées et les sessions ne traversent qu'un seul
  lien ; deux routeurs intermédiaires ne se voient pas à travers un tiers
  (les écarts restants sont listés dans la section relais).
- Découverte réseau limitée aux versions 0/1 (port 9956) et 2 (mDNS, port
  5353) du service de noms IP : seuls les pairs annonçant un endpoint TCP
  IPv4 sont rejoints (pas d'IPv6).
- Clés `argN` des match rules ignorées ; les serials des signaux rejoués du
  cache gardent leur valeur d'origine.
- Le cache sessionless n'est pas purgé à la déconnexion de l'émetteur.

## Tests

Le module `tests` de `alljoyn-router/src/lib.rs` exécute des scénarios TCP de
bout en bout avec le client `alljoyn` : routage d'appels client à client,
demande/libération/file d'attente de noms, découverte et pertes d'annonces,
livraison par match rules, retrait de règle, rejeu sessionless, et cycle
complet des sessions (bind, join accepté/refusé, signaux de session dans les
deux sens, leave, `SessionLost` à la déconnexion de l'hôte). Deux scénarios
couvrent le relais bus-à-bus entre deux routeurs : découverte, annonce,
appel, session et perte de session de bout en bout, puis synchronisation des
match rules avec une annonce tardive. Le module `discovery.rs` ajoute ses
propres tests : encodage/décodage des paquets du service de noms (y compris
les paquets marqués `U`, les paquets de version 1 et le rejet des versions
inconnues), sémantique des
wildcards, table des pairs (trouvés, perdus, retirés, expiration), notification
des abonnés de la découverte via une vraie connexion TCP, exposition locale
des noms découverts à un client en recherche globale (livraison, propriétaire
résolu par `GetNameOwner`, rejeu à un abonnement tardif), établissement d'un
lien de relais vers un pair découvert dès qu'un client a une match rule
(liens par intérêt) et échange de paquets sur le multicast réel. Le module
`mdns.rs` ajoute les tests du codage/décodage des paquets mDNS (annonce,
retrait, recherche, rejet de ses propres paquets, critères à wildcard) et
`discovery.rs` un scénario de bout en bout en version 2 seule : un routeur
limité au mDNS découvre un pair, l'importe et établit le lien de relais dès
qu'un client local a une match rule. Les lancer
avec :

```sh
cargo test -p alljoyn-router
```
