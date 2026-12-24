use contracts::protocol::WorkerUpdate;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

type AnyError = Box<dyn std::error::Error + Send + Sync>;

/// Настройки одного systemd-инстанса самообновления.
#[derive(Debug)]
struct Config {
    /// JSON-файл, атомарно созданный воркером.
    request_path: PathBuf,

    /// Бинарник текущего инстанса, который будет заменён.
    binary_path: PathBuf,

    /// EnvironmentFile с версией, запускаемой после обновления.
    version_file: PathBuf,

    /// Systemd unit основного процесса воркера.
    unit: String,

    /// Идентификатор для проверки heartbeat через API.
    worker_id: String,

    /// Базовый URL публичного HTTP API.
    server_http_url: String,

    /// Bearer-токен для запроса статуса воркера.
    api_token: String,

    /// Максимальное время ожидания heartbeat целевой версии.
    health_timeout: Duration,

    /// Максимально допустимый размер скачиваемого артефакта.
    max_artifact_bytes: u64,
}

impl Config {
    /// Читает и проверяет настройки update service из окружения.
    fn from_env() -> Result<Self, AnyError> {
        let instance = required_env("WORKER_INSTANCE")?;
        let (queue, replica) = instance
            .split_once(':')
            .ok_or("WORKER_INSTANCE must have the form queue:replica")?;
        let worker_id = std::env::var("WORKER_ID").unwrap_or_else(|_| {
            let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "worker".into());
            format!("{hostname}-{queue}-{replica}")
        });

        Ok(Self {
            request_path: required_env("WORKER_UPDATE_REQUEST")?.into(),
            binary_path: required_env("WORKER_BINARY")?.into(),
            version_file: required_env("WORKER_VERSION_FILE")?.into(),
            unit: required_env("WORKER_UNIT")?,
            worker_id,
            server_http_url: required_env("SERVER_HTTP_URL")?,
            api_token: std::env::var("SERVER_API_TOKEN").unwrap_or_default(),
            health_timeout: Duration::from_secs(env_u64("WORKER_UPDATE_HEALTH_TIMEOUT", 90)?),
            max_artifact_bytes: env_u64("WORKER_UPDATE_MAX_BYTES", 512 * 1024 * 1024)?,
        })
    }
}

/// Часть ответа worker API, необходимая для подтверждения запуска.
#[derive(Debug, Deserialize)]
struct WorkerStatus {
    /// Версия из последнего heartbeat.
    version: String,

    /// Online/offline состояние по свежести heartbeat.
    status: String,
}

#[tokio::main]
/// Выполняет одно обновление и удаляет обработанный request file.
async fn main() -> Result<(), AnyError> {
    let config = Config::from_env()?;
    let result = update(&config).await;
    if let Err(error) = &result {
        eprintln!("worker update failed: {error}");
    }
    let _ = std::fs::remove_file(&config.request_path);
    result
}

/// Скачивает, устанавливает и проверяет новую версию с откатом при неудаче.
async fn update(config: &Config) -> Result<(), AnyError> {
    validate_worker_id(&config.worker_id)?;
    let update: WorkerUpdate = serde_json::from_slice(&std::fs::read(&config.request_path)?)?;
    validate_update(&update)?;
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(60))
        .build()?;
    let new_binary = sibling(&config.binary_path, &format!("new-{}", std::process::id()));
    let backup = sibling(&config.binary_path, "rollback");

    if let Err(error) = download(&client, &update, &new_binary, config.max_artifact_bytes).await {
        let _ = std::fs::remove_file(&new_binary);
        return Err(error);
    }
    let previous_version = read_version(&config.version_file)?;
    systemctl(&["stop", &config.unit])?;

    if let Err(error) = install(&config.binary_path, &new_binary, &backup) {
        let _ = systemctl(&["start", &config.unit]);
        return Err(error);
    }
    if let Err(error) = write_version(&config.version_file, &update.version) {
        return rollback(config, &backup, previous_version, error).await;
    }
    if let Err(error) = systemctl(&["start", &config.unit]) {
        return rollback(config, &backup, previous_version, error).await;
    }

    match wait_for_heartbeat(config, &client, &update.version).await {
        Ok(()) => {
            let _ = std::fs::remove_file(backup);
            eprintln!(
                "worker {} updated to {} and confirmed by heartbeat",
                config.worker_id, update.version
            );
            Ok(())
        }
        Err(error) => rollback(config, &backup, previous_version, error).await,
    }
}

/// Скачивает артефакт с ограничением размера и проверкой SHA-256.
async fn download(
    client: &Client,
    update: &WorkerUpdate,
    destination: &Path,
    max_bytes: u64,
) -> Result<(), AnyError> {
    let mut response = client
        .get(&update.artifact_url)
        .send()
        .await?
        .error_for_status()?;
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .await?;
    let mut hasher = Sha256::new();
    let mut size = 0u64;
    while let Some(chunk) = response.chunk().await? {
        size = size
            .checked_add(chunk.len() as u64)
            .ok_or("artifact size overflow")?;
        if size > max_bytes {
            return Err(format!("artifact exceeds {max_bytes} bytes").into());
        }
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
    }
    file.sync_all().await?;
    drop(file);
    let actual = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    if actual != update.sha256.to_ascii_lowercase() {
        return Err(format!(
            "artifact sha256 mismatch: expected {}, got {actual}",
            update.sha256
        )
        .into());
    }
    let mut permissions = std::fs::metadata(destination)?.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
    }
    std::fs::set_permissions(destination, permissions)?;
    Ok(())
}

/// Сохраняет старый бинарник hard link’ом и атомарно устанавливает новый.
fn install(binary: &Path, new_binary: &Path, backup: &Path) -> Result<(), AnyError> {
    if !binary.is_file() {
        return Err(format!("worker binary does not exist: {}", binary.display()).into());
    }
    let _ = std::fs::remove_file(backup);
    std::fs::hard_link(binary, backup)?;
    std::fs::rename(new_binary, binary)?;
    std::fs::File::open(binary.parent().ok_or("binary path has no parent")?)?.sync_all()?;
    Ok(())
}

/// Ждёт online heartbeat с целевой версией до настроенного deadline.
async fn wait_for_heartbeat(
    config: &Config,
    client: &Client,
    target_version: &str,
) -> Result<(), AnyError> {
    let url = format!(
        "{}/v1/workers/{}",
        config.server_http_url.trim_end_matches('/'),
        config.worker_id
    );
    let deadline = tokio::time::Instant::now() + config.health_timeout;
    loop {
        let mut request = client.get(&url);
        if !config.api_token.is_empty() {
            request = request.bearer_auth(&config.api_token);
        }
        match request.send().await {
            Ok(response) if response.status() == StatusCode::OK => {
                if let Ok(worker) = response.json::<WorkerStatus>().await
                    && worker.status == "online"
                    && worker.version == target_version
                {
                    return Ok(());
                }
            }
            Ok(response) if response.status() == StatusCode::NOT_FOUND => {}
            Ok(response) => {
                eprintln!("heartbeat check returned HTTP {}", response.status());
            }
            Err(error) => eprintln!("heartbeat check failed: {error}"),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "worker {} did not confirm version {target_version} within {:?}",
                config.worker_id, config.health_timeout
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Восстанавливает предыдущие бинарник и версию, затем перезапускает воркер.
async fn rollback(
    config: &Config,
    backup: &Path,
    previous_version: Option<String>,
    cause: AnyError,
) -> Result<(), AnyError> {
    let stop_result = systemctl(&["stop", &config.unit]);
    let restore_result = std::fs::rename(backup, &config.binary_path).map_err(AnyError::from);
    let version_result = match previous_version {
        Some(version) => write_version(&config.version_file, &version),
        None => match std::fs::remove_file(&config.version_file) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        },
    };
    let start_result = systemctl(&["start", &config.unit]);
    stop_result?;
    restore_result?;
    version_result?;
    start_result?;
    Err(format!("{cause}; previous binary restored").into())
}

/// Читает предыдущую версию из `WORKER_VERSION` для последующего отката.
fn read_version(path: &Path) -> Result<Option<String>, AnyError> {
    let content = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let version = content
        .strip_prefix("WORKER_VERSION=")
        .ok_or("version file must contain WORKER_VERSION")?
        .trim();
    validate_version(version)?;
    Ok(Some(version.to_string()))
}

/// Атомарно записывает целевую версию в systemd EnvironmentFile.
fn write_version(path: &Path, version: &str) -> Result<(), AnyError> {
    validate_version(version)?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = sibling(path, &format!("tmp-{}", std::process::id()));
    std::fs::write(&temporary, format!("WORKER_VERSION={version}\n"))?;
    std::fs::File::open(&temporary)?.sync_all()?;
    std::fs::rename(temporary, path)?;
    Ok(())
}

/// Выполняет безопасную команду `systemctl` и возвращает stderr при ошибке.
fn systemctl(arguments: &[&str]) -> Result<(), AnyError> {
    let output = std::process::Command::new("systemctl")
        .args(arguments)
        .output()?;
    if output.status.success() {
        return Ok(());
    }
    Err(format!(
        "systemctl {} failed: {}",
        arguments.join(" "),
        String::from_utf8_lossy(&output.stderr).trim()
    )
    .into())
}

/// Формирует путь temporary или backup-файла рядом с исходным.
fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let file_name = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("worker");
    path.with_file_name(format!("{file_name}.{suffix}"))
}

/// Проверяет схему, версию, URL и контрольную сумму команды обновления.
fn validate_update(update: &WorkerUpdate) -> Result<(), AnyError> {
    if update.schema_version != contracts::protocol::SCHEMA_VERSION {
        return Err("unsupported worker update schema".into());
    }
    validate_version(&update.version)?;
    if !(update.artifact_url.starts_with("https://") || update.artifact_url.starts_with("http://"))
    {
        return Err("artifact_url must use HTTP or HTTPS".into());
    }
    if update.sha256.len() != 64 || !update.sha256.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err("sha256 must contain 64 hexadecimal characters".into());
    }
    Ok(())
}

/// Разрешает только версии, безопасные для записи в EnvironmentFile.
fn validate_version(version: &str) -> Result<(), AnyError> {
    if version.is_empty()
        || !version
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err("version must contain only letters, digits, '.', '_' or '-'".into());
    }
    Ok(())
}

/// Проверяет worker ID как один безопасный NATS subject token.
fn validate_worker_id(worker_id: &str) -> Result<(), AnyError> {
    if worker_id.is_empty()
        || !worker_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
    {
        return Err("worker id must be one NATS subject token".into());
    }
    Ok(())
}

/// Возвращает обязательную непустую переменную окружения или ошибку.
fn required_env(name: &str) -> Result<String, AnyError> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{name} must be set").into())
}

/// Читает положительное целое из окружения или возвращает default.
fn env_u64(name: &str, default: u64) -> Result<u64, AnyError> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => value
            .parse()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| format!("{name} must be a positive integer").into()),
        _ => Ok(default),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет установку нового бинарника и восстановление из backup.
    fn installs_new_binary_and_keeps_rollback_copy() {
        let directory =
            std::env::temp_dir().join(format!("worker-updater-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&directory).unwrap();
        let binary = directory.join("worker");
        let new_binary = directory.join("worker.new");
        let backup = directory.join("worker.rollback");
        std::fs::write(&binary, b"old").unwrap();
        std::fs::write(&new_binary, b"new").unwrap();
        install(&binary, &new_binary, &backup).unwrap();
        assert_eq!(std::fs::read(&binary).unwrap(), b"new");
        assert_eq!(std::fs::read(&backup).unwrap(), b"old");
        std::fs::rename(&backup, &binary).unwrap();
        assert_eq!(std::fs::read(&binary).unwrap(), b"old");
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    /// Проверяет чтение предыдущей версии из EnvironmentFile.
    fn reads_previous_version_for_rollback() {
        let path =
            std::env::temp_dir().join(format!("worker-version-{}.env", uuid::Uuid::now_v7()));
        write_version(&path, "1.0.0").unwrap();
        assert_eq!(read_version(&path).unwrap().as_deref(), Some("1.0.0"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    /// Проверяет отклонение небезопасной версии, URL и SHA-256.
    fn rejects_unsafe_versions_and_invalid_checksums() {
        assert!(validate_version("1.2.3-rc_1").is_ok());
        assert!(validate_version("1.2.3\nMALICIOUS=true").is_err());
        let update = WorkerUpdate {
            schema_version: 1,
            version: "1.2.3".into(),
            artifact_url: "file:///tmp/worker".into(),
            sha256: "bad".into(),
            queue: None,
            language: None,
        };
        assert!(validate_update(&update).is_err());
    }
}
