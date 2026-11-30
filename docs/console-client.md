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
Le client associe chaque annonce à un nom annoncé dont le propriétaire est
encore actif, car le routeur peut rejouer des annonces sessionless anciennes.
Une application peut toutefois garder son nom tout en ayant déjà libéré son
port de session ; dans ce cas, `inspect` signale l'échec de jonction.

## Commandes

- `list` affiche les services et objets annoncés ; leur numéro sert dans les
  commandes suivantes.
- `inspect <numéro>` rejoint la session du service, introspecte ses objets et
  liste les méthodes avec leurs signatures.
- `call <numéro> <chemin> <interface.méthode> [arguments JSON]` appelle une
  méthode. Les arguments sont un tableau JSON dans l'ordre de la signature.
- `help` affiche l'aide et `quit` ou `exit` termine le programme.

Exemple avec `expose_service` :

```text
alljoyn> list
1. :service.1 (session port 10000, not joined)
   /org/example/Service: org.example.Service
alljoyn> inspect 1
Methods at /org/example/Service:
  org.freedesktop.DBus.Introspectable.Introspect() -> s
  org.example.Service.Echo(s) -> s
alljoyn> call 1 /org/example/Service org.example.Service.Echo ["hello"]
[
  "hello"
]
```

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
