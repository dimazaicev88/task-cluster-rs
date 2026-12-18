use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;
use task_runner_rs::config::Config;

fn main() {
    let current_dir = env::current_dir().expect("Cannot get current directory");
    let env_file = current_dir.join(".env");

    if env_file.is_file() {
        load_dotenv_in_env_vars(&env_file, false).expect("Cannot load .env file");
    }

    let cfg = Config::init_from_env().expect("Could not load environment config");
    println!("{:?}", cfg);
}
