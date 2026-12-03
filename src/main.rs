use std::io::BufRead;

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
    if matches!(&command, Command::HashPassword) {
        let password = read_password()?;
        println!("{}", config::hash_password(&password)?);
        return Ok(());
    }
    let (config_path, explicit) = match config {
        Some(path) => (path, true),
        None => (xdg::config_file()?, false),
    };
    // 显式指定的配置缺失时必须失败；默认路径缺失才退回开发用默认值。
    let config = match (&command, explicit) {
        (Command::Check, true) => Config::load_for_check(&config_path)?,
        (Command::Check, false) => Config::load_or_default_for_check(&config_path)?,
        (_, true) => Config::load(&config_path)?,
        (_, false) => Config::load_or_default(&config_path)?,
    };

    match command {
        Command::Server => {
            telemetry::init(&config.logging)?;
            server::run(config).await
        }
        Command::Check => {
            println!("{}", toml::to_string_pretty(&config.redacted())?);
            Ok(())
        }
        Command::HashPassword => unreachable!("hash-password handled before config load"),
        Command::Migrate => bootstrap::run_migrations(&config).await,
        Command::ClientToken { command } => client_token::run(&config, command).await,
    }
}

fn read_password() -> anyhow::Result<String> {
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    let password = line.trim_end_matches(['\r', '\n']).to_owned();
    if password.is_empty() {
        anyhow::bail!("no password provided on stdin");
    }
    Ok(password)
}
