# Données d'introspection typées

Le crate `alljoyn-introspection` parse le XML brut retourné par
`ProxyObject::introspect` en un arbre Rust typé. Il est indépendant du crate
`alljoyn` et peut donc aussi être utilisé avec des réponses d'introspection
obtenues par un autre client D-Bus ou AllJoyn.

```rust,ignore
let xml = proxy.introspect().await?;
let node = alljoyn_introspection::parse(&xml)?;

for interface in &node.interfaces {
    println!("Interface {}", interface.name);
    for method in &interface.methods {
        println!(
            "{}({}) -> {}",
            method.name,
            method.input_signature(),
            method.output_signature()
        );
    }
}
```

Le résultat est un arbre `Node` contenant ses interfaces et ses nœuds enfants.
Chaque `Interface` expose ses méthodes, signaux, propriétés et annotations.
Les arguments conservent leur nom éventuel, leur direction et leur
`TypeSignature`, validée comme un type D-Bus/AllJoyn complet. La direction par
défaut des arguments de méthode est `In` ; celle des arguments de signal est
`Out`.

Le parseur retourne `IntrospectionError` pour le XML mal formé, les attributs
requis manquants, les types invalides ou une structure inattendue. La méthode
`input_signature()` et les méthodes analogues construisent les signatures
concaténées attendues pour un appel ou un retour D-Bus.
