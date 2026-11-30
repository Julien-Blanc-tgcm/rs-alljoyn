use alljoyn_router::Router;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9955".to_owned());
    let router = Router::bind(address.as_str()).await?;
    println!(
        "AllJoyn router listening on {} (guid {})",
        router.local_addr()?,
        router.global_guid()
    );
    router.run().await?;
    Ok(())
}
