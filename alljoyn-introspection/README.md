# alljoyn-introspection

Standalone parser and typed data model for D-Bus/AllJoyn introspection XML. It
does not depend on the `alljoyn` runtime crate, so it can also parse XML
obtained from another D-Bus or AllJoyn client.

## Usage

```rust
use alljoyn_introspection::parse;

let xml = r#"<node name="/example">
  <interface name="org.example.Control">
    <method name="Set">
      <arg name="enabled" type="b" direction="in"/>
      <arg name="status" type="s" direction="out"/>
    </method>
    <signal name="Changed"><arg name="enabled" type="b"/></signal>
    <property name="Enabled" type="b" access="readwrite"/>
  </interface>
</node>"#;

let node = parse(xml)?;
let interface = &node.interfaces[0];
let method = &interface.methods[0];

assert_eq!(method.input_signature(), "b");
assert_eq!(method.output_signature(), "s");
assert_eq!(interface.signals[0].signature(), "b");
# Ok::<(), Box<dyn std::error::Error>>(())
```

`parse` returns a `Node` tree with child nodes, interfaces, methods, signals,
properties and annotations. Each argument and property carries a validated
`TypeSignature`; method arguments also preserve names and `In`/`Out` direction.
Malformed XML, missing required attributes, invalid signatures and unexpected
element nesting are reported as `IntrospectionError`.

See [`docs/introspection.md`](../docs/introspection.md) for the model and
integration with `ProxyObject::introspect`.
