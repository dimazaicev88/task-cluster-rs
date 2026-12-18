use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;

#[derive(Envconfig, Debug)]
pub struct Config {
    #[envconfig(from = "SUBJECT_NAME")]
    subject_name: String,

    #[envconfig(from = "STREAM_NAME")]
    stream_name: String,

    #[envconfig(from = "CONSUMER_NAME")]
    consumer_name: String,

    #[envconfig(from = "NATS_URL")]
    nats_url: String,

    #[envconfig(from = "HTTP_SERVER_PORT", default = "9100")]
    http_server_port: u16,

    #[envconfig(nested)]
    db: DbConfig,
}

#[derive(Envconfig, Debug)]
pub struct DbConfig {
    #[envconfig(from = "DB_LOGIN")]
    login: String,

    #[envconfig(from = "DB_PASSWORD")]
    password: String,

    #[envconfig(from = "DB_HOST")]
    host: String,

    #[envconfig(from = "DB_NAME")]
    data_base_name: String,

    #[envconfig(from = "DB_PORT", default = "3600")]
    port: u16,
}

fn get_config() -> Config {
    let current_dir = env::current_dir().expect("Cannot get current directory");
    let env_file = current_dir.join(".env");

    if env_file.is_file() {
        load_dotenv_in_env_vars(&env_file, false).expect("Cannot load .env file");
    }

    let cfg = Config::init_from_env().expect("Could not load environment config");

    cfg
}
