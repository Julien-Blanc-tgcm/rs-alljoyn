use alljoyn_router::{Router, TraceLevel};

/// Parses the command line: an optional listen address, the addresses of
/// routing nodes to connect to as relay links, and verbosity flags
/// (`-v`/`--verbose`, `-vv`/`--debug`, `--trace`). The trace level can also
/// be set with the `ALLJOYN_ROUTER_TRACE` (or `ALLJOYN_TRACE`) environment
/// variable, which [`Router::bind`] applies; an explicit flag takes
/// precedence over it.
fn parse_arguments() -> Result<(String, Vec<String>, Option<TraceLevel>), String> {
    let mut address: Option<String> = None;
    let mut relays: Vec<String> = Vec::new();
    let mut verbose_count = 0u32;
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "-h" | "--help" => {
                print_help();
                std::process::exit(0);
            }
            "-v" | "--verbose" => verbose_count += 1,
            "-vv" | "--debug" => verbose_count = verbose_count.max(2),
            "--trace" => verbose_count = verbose_count.max(3),
            other if other.starts_with('-') => {
                return Err(format!("unknown option {other}"));
            }
            other if address.is_none() => address = Some(other.to_owned()),
            other => relays.push(other.to_owned()),
        }
    }
    let level = match verbose_count {
        0 => None,
        1 => Some(TraceLevel::Info),
        2 => Some(TraceLevel::Debug),
        _ => Some(TraceLevel::Trace),
    };
    Ok((
        address.unwrap_or_else(|| "127.0.0.1:9955".to_owned()),
        relays,
        level,
    ))
}

fn print_help() {
    println!(
        "Usage: alljoyn-router [OPTIONS] [ADDRESS [RELAY...]]\n\
         \n\
         Runs an AllJoyn TCP message router listening on ADDRESS (default\n\
         127.0.0.1:9955) and optionally connects to RELAY addresses as\n\
         bus-to-bus links.\n\
         \n\
         Options:\n\
           -v, --verbose   trace lifecycle events (info)\n\
           -vv, --debug    also trace routing decisions (debug)\n\
           --trace         also trace every message (trace)\n\
           -h, --help      print this help\n\
         \n\
         The trace level can also be set with the ALLJOYN_ROUTER_TRACE (or\n\
         ALLJOYN_TRACE) environment variable: a level name (error, warn,\n\
         info, debug, trace) or a numeric verbosity 0-7. Without any of\n\
         these the router only reports failures (warn)."
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (address, relays, level) = parse_arguments().map_err(|error| {
        eprintln!("{error}");
        eprintln!("Run with --help for usage.");
        error
    })?;
    let router = Router::bind(address.as_str()).await?;
    if let Some(level) = level {
        router.set_trace_level(level);
    }
    println!(
        "AllJoyn router listening on {} (guid {})",
        router.local_addr()?,
        router.global_guid()
    );
    for target in &relays {
        match tokio::time::timeout(
            std::time::Duration::from_secs(10),
            router.connect_relay(target.as_str()),
        )
        .await
        {
            Ok(Ok(link_name)) => println!("Relay link to {target} established as {link_name}"),
            Ok(Err(error)) => eprintln!("Relay link to {target} failed: {error}"),
            Err(_) => eprintln!("Relay link to {target} timed out"),
        }
    }
    router.run().await?;
    Ok(())
}
