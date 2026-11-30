# alljoyn-macros

Procedural macros for declaring AllJoyn services in Rust. The main `alljoyn`
crate re-exports these macros, so applications will generally import them from
`alljoyn`.

## Macros

- `#[alljoyn_service(name = "...", path = "...")]` configures the service bus
  name and the single object path exported by the annotated struct.
- `#[alljoyn_service_impl]` collects annotated methods and signals from an
  inherent `impl`, generating introspection XML, registration and dispatch
  helpers. Each member can specify its own interface, allowing several
  interfaces on the same object path.
- `#[derive(AllJoynValue)]` generates conversions for Rust structs represented
  as positional AllJoyn structs.

Example:

```rust,ignore
#[alljoyn_service(name = "org.example.Greeter", path = "/org/example/Greeter")]
struct Greeter;

#[alljoyn_service_impl]
impl Greeter {
    #[alljoyn_method(interface = "org.example.Greeter", name = "Echo")]
    async fn echo(&self, text: String) -> Result<String, String> {
        Ok(text)
    }
}
```

See [`docs/service-macros.md`](../docs/service-macros.md) for supported value
types, argument naming, signal emitters, registration and runtime constraints.
