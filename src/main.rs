use clap::Parser;
use rust_im_gateway::{
    bootstrap,
    cli::{Cli, Command},
    client_token,
    config::{self, Config},
    server, telemetry, xdg,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Cli { config, command } = Cli::parse();
    let config_path = match config {
        Some(path) => path,
        None => xdg::config_file()?,
    };
    let config = Config::load(&config_path)?;

    match command {
        Command::Server => {
            telemetry::init(&config.logging)?;
            server::run(config).await
        }
        Command::Check => {
            println!("{}", toml::to_string_pretty(&config)?);
            Ok(())
        }
        Command::HashPassword { password } => {
            println!("{}", config::hash_password(&password)?);
            Ok(())
        }
        Command::Migrate => bootstrap::run_migrations(&config).await,
        Command::ClientToken { command } => client_token::run(&config, command).await,
    }
}
