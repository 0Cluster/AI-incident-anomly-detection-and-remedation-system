//! Operator CLI for explicit control-plane inspection and reconciliation.

use ops_console::{OpsConsole, parse_args};

#[tokio::main]
async fn main() {
    let args = match parse_args(std::env::args().collect()) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("invalid arguments: {error}");
            std::process::exit(2);
        }
    };
    let token = match std::env::var("CONTROL_API_TOKEN") {
        Ok(token) if !token.is_empty() => token,
        _ => {
            eprintln!("CONTROL_API_TOKEN must be set");
            std::process::exit(2);
        }
    };
    let endpoint = args
        .options
        .get("endpoint")
        .map(String::as_str)
        .unwrap_or("http://127.0.0.1:7443");
    let mut console = match OpsConsole::connect(
        endpoint,
        token,
        args.options.get("ca").map(String::as_str),
        args.options.get("cert").map(String::as_str),
        args.options.get("key").map(String::as_str),
    )
    .await
    {
        Ok(console) => console,
        Err(error) => {
            eprintln!("connection failed: {error}");
            std::process::exit(1);
        }
    };
    match console.run(&args).await {
        Ok(output) => println!("{output}"),
        Err(error) => {
            eprintln!("command failed: {error}");
            std::process::exit(1);
        }
    }
}
