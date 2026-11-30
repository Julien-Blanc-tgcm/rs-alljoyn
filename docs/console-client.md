# Client console interactif AllJoyn

L'exemple `alljoyn_console` découvre les services qui publient `About.Announce`,
rejoint leur session, lit leurs interfaces par introspection et permet d'appeler
leurs méthodes.

```sh
cargo run --example alljoyn_console -- 127.0.0.1:9955
```

L'adresse est facultative ; par défaut le client se connecte au routeur sur
`127.0.0.1:9955`. Les services sans annonce About ne fournissent pas les chemins
nécessaires à cette découverte et n'apparaîtront donc pas dans la liste.
La console ajoute les services dès réception de `About.Announce` : certains
routeurs ne permettent pas de résoudre leurs noms AllJoyn avec `GetNameOwner`.
Les annonces About étant sessionless, une annonce ancienne peut aussi être
rejouée ; `inspect` tente la jonction et affiche l'erreur si le service n'est
plus joignable. Les noms annoncés dont le propriétaire est résolvable sont
affichés en complément, mais ne sont pas requis pour joindre le sender About.
Pour retirer les services disparus, la console interroge le routeur avec
`org.alljoyn.Bus.Ping` sur le nom unique du service. Les réponses
`UNKNOWN_NAME` et `UNREACHABLE` sont reconfirmées après un court délai, car
elles peuvent être transitoires pendant la mise à jour de la table de noms ;
une réponse positive conserve le service dans la liste. Cette vérification
peut retarder `list` de quelques secondes par service incertain.
La console active le keepalive du `BusAttachment` avec un `Peer.Ping` immédiat,
puis toutes les 10 secondes. Le keepalive est désactivé par défaut ; les autres
clients peuvent l'activer avec `bus.enable_keepalive(Duration::from_secs(10))`.
Si le routeur ferme tout de même la connexion, la console affiche la cause
rapportée par le transport.

## Commandes

- `list` affiche les services et objets annoncés ; leur numéro sert dans les
  commandes suivantes.
- `inspect <numéro>` rejoint la session du service, parse l'introspection
  typée de ses objets, puis liste interfaces, méthodes, signaux et propriétés.
- `call <numéro> <chemin> <interface.méthode> [arguments JSON]` appelle une
  méthode. Les arguments sont un tableau JSON dans l'ordre de la signature.
- `monitor <numéro> <interface>` rejoint la session si nécessaire et affiche
  les signaux de cette interface émis par le service choisi.
- `unmonitor <numéro> <interface>` arrête ce suivi.
- `help` affiche l'aide et `quit` ou `exit` termine le programme.

Exemple avec `expose_service` :

```text
alljoyn> list
1. :service.1 (session port 10000, not joined)
   /org/example/Service: org.example.Service
alljoyn> inspect 1
Introspection at /org/example/Service:
  Interface org.freedesktop.DBus.Introspectable
    Method Introspect() -> s
  Interface org.example.Service
    Method Echo(s) -> s
alljoyn> monitor 1 org.example.Service
Monitoring org.example.Service on service :service.1 (number 1).
[signal] :service.1 /org/example/Service org.example.Service.StatusChanged (u) [1]
alljoyn> call 1 /org/example/Service org.example.Service.Echo ["hello"]
[
  "hello"
]
```

Le moniteur couvre tous les membres signal de l'interface émis par le service,
sur tous leurs chemins d'objet. Les arguments sont décodés selon la signature
du signal ; `unmonitor` retire la règle correspondante auprès du routeur.

Les méthodes sans arguments peuvent être appelées sans tableau ou avec `[]`.
Les résultats sont toujours affichés comme un tableau JSON, y compris les
méthodes qui ne retournent aucune valeur (`[]`).

## JSON et types AllJoyn

Les types simples utilisent les chaînes, booléens et nombres JSON correspondants.
Les structures et tableaux utilisent des tableaux JSON. Un dictionnaire dont
les clés sont des chaînes utilise un objet JSON ; pour les autres types de clés,
utiliser un tableau de paires `[clé, valeur]`.

Les arguments de type variant (`v`) sont automatiquement enveloppés à partir
du type JSON fourni : chaîne en `s`, booléen en `b`, entier positif en `u` ou
`t`, entier négatif en `i` ou `x`, nombre décimal en `d`, objet en `a{sv}` et
tableau en tableau homogène lorsque ses éléments ont le même type. Un tableau
hétérogène devient `av`. JSON ne permet pas de déduire le type d'un tableau vide
ni de lever toutes les ambiguïtés numériques ; dans ces cas, fournir un variant
typé :

```json
{"$type":"as","$value":[]}
{"$type":"q","$value":42}
```

Les variants de sortie sont affichés avec le même format `{"$type":...,
"$value":...}` afin de préserver leur type. Les tableaux et dictionnaires
imbriqués restent représentés en JSON.
