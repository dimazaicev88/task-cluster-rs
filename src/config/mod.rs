use envconfig::Envconfig;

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