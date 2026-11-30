# alljoyn-wire

Primitives wire-level AllJoyn partagées par le client (`alljoyn`) et le
routeur (`alljoyn-router`) : framing des messages, signatures, valeurs de
corps, encodage et lignes d'authentification TCP.

## Modules

- `message` : `Message`, `HeaderField`, `MessageType`, `Endian`, décodage du
  corps (`Message::decode_body`).
- `body` : `Value`, `SignatureType`, `parse_signature`, validation des chemins
  d'objets.
- `encoder` : `encode_body` — l'unique chemin d'encodage des corps de messages
  (ne pas en ajouter un second, cf. `AGENTS.md`).
- `parser` : `read_message`, `MessageDecoder`, lecture incrémentale des
  messages sur un flux.
- `auth` : `read_auth_line` (lignes `AUTH`/`OK`/`ERROR` CRLF avec garde de
  longueur et validation ASCII) et `is_guid`.

Le crate est réexporté par `alljoyn` : les types et fonctions listés dans
`lib.rs` sont directement accessibles depuis `alljoyn::…`.

## Licence

BSL-1.0 (voir [`LICENSE`](../LICENSE) à la racine du dépôt).
