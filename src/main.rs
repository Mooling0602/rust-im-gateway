use clap::Parser;
use rust_im_gateway::{
    bootstrap,
    cli::{Cli, Command},
    config::{self, Config},
    connector, server, telemetry,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let config = Config::load(&cli.config)?;
    telemetry::init(&config.logging)?;

    match cli.command {
        Command::Server => server::run(config).await,
        Command::Check => {
            println!("{}", toml::to_string_pretty(&config)?);
            Ok(())
        }
        Command::HashPassword { password } => {
            println!("{}", config::hash_password(&password)?);
            Ok(())
        }
        Command::Migrate => bootstrap::run_migrations(&config).await,
        Command::Mock => connector::run_mock(config).await,
        Command::Node => anyhow::bail!("node runtime not implemented yet"),
    }
}
