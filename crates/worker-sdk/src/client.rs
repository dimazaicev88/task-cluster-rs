use contracts::task_cluster::v1::task_service_client::TaskServiceClient;
use contracts::task_cluster::v1::{CancelTaskRequest, EnqueueRequest, GetTaskRequest};
pub use contracts::task_cluster::v1::{
    CancelTaskResponse, ListTasksRequest, ListTasksResponse, TaskAccepted, TaskEventType,
    TaskState, TaskStatus, WatchTaskRequest, watch_response,
};
use futures_util::StreamExt;
use serde_json::Value;
use std::fmt::{Display, Formatter};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Response, Status};

/// Настройки пере используемого gRPC-подключения клиента.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Адрес сервера; `https://` включает TLS.
    pub grpc_addr: String,

    /// Bearer-токен, передаваемый в metadata `authorization`.
    pub api_token: String,

    /// Таймаут подключения и unary RPC.
    pub request_timeout: Duration,

    /// Число повторных попыток безопасных запросов.
    pub max_retries: usize,

    /// Путь к дополнительному CA certificate для TLS.
    pub tls_ca_cert: String,

    /// Необязательное TLS domain name для проверки сертификата.
    pub tls_domain: String,

    /// Максимальный размер входящего сообщения в байтах.
    pub max_decoding_message_size: usize,

    /// Максимальный размер исходящего сообщения в байтах.
    pub max_encoding_message_size: usize,
}

impl Default for ClientConfig {
    /// Создаёт настройки локального gRPC-клиента без auth и TLS.
    fn default() -> Self {
        Self {
            grpc_addr: "127.0.0.1:50051".into(),
            api_token: String::new(),
            request_timeout: Duration::from_secs(10),
            max_retries: 2,
            tls_ca_cert: String::new(),
            tls_domain: String::new(),
            max_decoding_message_size: 4 * 1024 * 1024,
            max_encoding_message_size: 4 * 1024 * 1024,
        }
    }
}

/// Задача, переданная клиентом для постановки в очередь.
#[derive(Debug, Clone)]
pub struct TaskSubmission {
    /// Целевая очередь.
    pub queue: String,

    /// Тип доменного обработчика.
    pub kind: String,

    /// Входные данные задачи.
    pub payload: Value,

    /// Ключ, разрешающий безопасный retry enqueue.
    pub idempotency_key: Option<String>,
}

/// Параметры ожидания терминального состояния задачи.
#[derive(Debug, Clone, Copy)]
pub struct WaitOptions {
    /// Максимальное время ожидания, не отменяющее саму задачу.
    pub timeout: Duration,
}
impl Default for WaitOptions {
    /// Устанавливает таймаут ожидания 60 секунд.
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(60),
        }
    }
}

/// Типизированная ошибка gRPC-клиента или ожидания результата.
#[derive(Debug)]
pub enum ClientError {
    InvalidArgument(String),
    Unauthenticated(String),
    NotFound(String),
    Conflict(String),
    DeadlineExceeded(String),
    Unavailable(String),
    WaitTimeout,
    Transport(String),
    Rpc(Code, String),
}

impl Display for ClientError {
    /// Форматирует ошибку для журнала или вызвавшего приложения.
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidArgument(message)
            | Self::Unauthenticated(message)
            | Self::NotFound(message)
            | Self::Conflict(message)
            | Self::DeadlineExceeded(message)
            | Self::Unavailable(message)
            | Self::Transport(message) => formatter.write_str(message),
            Self::WaitTimeout => formatter.write_str("timed out waiting for task completion"),
            Self::Rpc(code, message) => write!(formatter, "gRPC {code}: {message}"),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<Status> for ClientError {
    /// Маппит gRPC status code в типизированную ошибку SDK.
    fn from(status: Status) -> Self {
        let message = status.message().to_string();
        match status.code() {
            Code::InvalidArgument => Self::InvalidArgument(message),
            Code::Unauthenticated | Code::PermissionDenied => Self::Unauthenticated(message),
            Code::NotFound => Self::NotFound(message),
            Code::FailedPrecondition | Code::AlreadyExists | Code::Aborted => {
                Self::Conflict(message)
            }
            Code::DeadlineExceeded => Self::DeadlineExceeded(message),
            Code::Unavailable => Self::Unavailable(message),
            code => Self::Rpc(code, message),
        }
    }
}

/// Общие параметры и лениво создаваемый канал gRPC.
#[derive(Clone)]
struct Connection {
    /// Конфигурация, общая для клиента и inspector.
    config: Arc<ClientConfig>,

    /// Настроенный endpoint с keepalive и TLS.
    endpoint: Endpoint,

    /// Канал, создаваемый один раз при первом async-вызове.
    channel: Arc<tokio::sync::OnceCell<Channel>>,

    /// Подготовленное значение bearer metadata.
    authorization: Option<MetadataValue<tonic::metadata::Ascii>>,
}

impl Connection {
    /// Валидирует конфигурацию и готовит endpoint без запуска runtime.
    fn new(config: ClientConfig) -> Result<Self, ClientError> {
        if config.grpc_addr.trim().is_empty() {
            return Err(ClientError::InvalidArgument(
                "grpc_addr must not be empty".into(),
            ));
        }
        if config.request_timeout.is_zero() {
            return Err(ClientError::InvalidArgument(
                "request_timeout must be greater than zero".into(),
            ));
        }
        let address = if config.grpc_addr.contains("://") {
            config.grpc_addr.clone()
        } else {
            format!("http://{}", config.grpc_addr)
        };
        if config.max_decoding_message_size == 0 || config.max_encoding_message_size == 0 {
            return Err(ClientError::InvalidArgument(
                "gRPC message size limits must be greater than zero".into(),
            ));
        }
        let tls_enabled = address.starts_with("https://");
        let mut endpoint = Endpoint::from_shared(address)
            .map_err(|error| ClientError::InvalidArgument(error.to_string()))?
            .connect_timeout(config.request_timeout)
            .timeout(config.request_timeout)
            .tcp_keepalive(Some(Duration::from_secs(60)))
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_timeout(Duration::from_secs(10))
            .keep_alive_while_idle(true);

        if tls_enabled {
            let mut tls = ClientTlsConfig::new().with_enabled_roots();
            if !config.tls_ca_cert.is_empty() {
                let ca = std::fs::read(&config.tls_ca_cert).map_err(|error| {
                    ClientError::InvalidArgument(format!(
                        "can't read TLS CA certificate {}: {error}",
                        config.tls_ca_cert
                    ))
                })?;
                tls = tls.ca_certificate(Certificate::from_pem(ca));
            }
            if !config.tls_domain.is_empty() {
                tls = tls.domain_name(&config.tls_domain);
            }
            endpoint = endpoint
                .tls_config(tls)
                .map_err(|error| ClientError::InvalidArgument(error.to_string()))?;
        }

        let authorization = if config.api_token.is_empty() {
            None
        } else {
            Some(
                MetadataValue::try_from(format!("Bearer {}", config.api_token))
                    .map_err(|error| ClientError::InvalidArgument(error.to_string()))?,
            )
        };

        Ok(Self {
            config: Arc::new(config),
            endpoint,
            channel: Arc::new(tokio::sync::OnceCell::new()),
            authorization,
        })
    }

    /// Возвращает клиент с общим каналом, при необходимости устанавливая соединение.
    async fn client(&self) -> Result<TaskServiceClient<Channel>, ClientError> {
        let endpoint = self.endpoint.clone();
        let channel = self
            .channel
            .get_or_try_init(|| endpoint.connect())
            .await
            .map_err(|error| ClientError::Transport(format!("{error:?}")))?;
        Ok(TaskServiceClient::new(channel.clone())
            .max_decoding_message_size(self.config.max_decoding_message_size)
            .max_encoding_message_size(self.config.max_encoding_message_size))
    }

    /// Добавляет auth metadata и, для unary RPC, deadline к запросу.
    fn request<T>(&self, message: T, with_timeout: bool) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(authorization) = &self.authorization {
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
        }
        if with_timeout {
            request.set_timeout(self.config.request_timeout);
        }
        request
    }

    /// Выполняет unary RPC с retry только при явном разрешении вызывающей операции.
    async fn unary<T, R, F, Fut>(
        &self,
        message: T,
        retry: bool,
        mut call: F,
    ) -> Result<R, ClientError>
    where
        T: Clone,
        F: FnMut(TaskServiceClient<Channel>, Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let attempts = if retry {
            self.config.max_retries.saturating_add(1)
        } else {
            1
        };

        for attempt in 0..attempts {
            let request = self.request(message.clone(), true);
            let client = match self.client().await {
                Ok(client) => client,
                Err(_) if retry && attempt + 1 < attempts => {
                    tokio::time::sleep(retry_delay(attempt)).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            match call(client, request).await {
                Ok(response) => return Ok(response.into_inner()),
                Err(status) if retry && attempt + 1 < attempts && is_retryable(status.code()) => {
                    tokio::time::sleep(retry_delay(attempt)).await;
                }
                Err(status) => return Err(status.into()),
            }
        }
        unreachable!("retry loop always returns")
    }
}

/// Producer-клиент для постановки задач и ожидания их результата.
#[derive(Clone)]
pub struct TaskClient {
    /// Канал и настройки, разделяемые клонами клиента.
    connection: Connection,
}

impl TaskClient {
    /// Создаёт клиент без обязательного активного Tokio runtime.
    pub fn new(config: ClientConfig) -> Result<Self, ClientError> {
        Ok(Self {
            connection: Connection::new(config)?,
        })
    }

    /// Возвращает конфигурацию, с которой создан клиент.
    pub fn config(&self) -> &ClientConfig {
        &self.connection.config
    }

    /// Создаёт inspector, использующий тот же gRPC-канал.
    pub fn inspector(&self) -> TaskInspector {
        TaskInspector {
            connection: self.connection.clone(),
        }
    }

    /// Ставит задачу в очередь; retry применяется только с idempotency key.
    pub async fn enqueue(&self, submission: TaskSubmission) -> Result<TaskAccepted, ClientError> {
        let retry = submission.idempotency_key.is_some();
        let request = EnqueueRequest {
            queue: submission.queue,
            kind: submission.kind,
            payload_json: serde_json::to_vec(&submission.payload)
                .map_err(|error| ClientError::InvalidArgument(error.to_string()))?,
            idempotency_key: submission.idempotency_key.unwrap_or_default(),
        };
        self.connection
            .unary(request, retry, |mut client, request| async move {
                client.enqueue(request).await
            })
            .await
    }

    /// Ожидает терминальный статус через `Watch` с reconnect и resume.
    pub async fn wait(
        &self,
        task_id: &str,
        options: WaitOptions,
    ) -> Result<TaskStatus, ClientError> {
        if options.timeout.is_zero() {
            return Err(ClientError::InvalidArgument(
                "wait timeout must be greater than zero".into(),
            ));
        }
        tokio::time::timeout(options.timeout, self.wait_inner(task_id))
            .await
            .map_err(|_| ClientError::WaitTimeout)?
    }

    /// Реализует цикл чтения и восстановления `Watch` без внешнего таймаута.
    async fn wait_inner(&self, task_id: &str) -> Result<TaskStatus, ClientError> {
        let mut resume_after_event_id = None;
        let mut retry_attempt = 0usize;
        loop {
            let request = WatchTaskRequest {
                task_id: task_id.to_string(),
                resume_after_event_id: resume_after_event_id.clone(),
            };
            let request = self.connection.request(request, false);
            let stream = match self.connection.client().await {
                Ok(mut client) => client.watch(request).await,
                Err(ClientError::Transport(_)) => {
                    reconnect_delay(&mut retry_attempt).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let mut stream = match stream {
                Ok(response) => response.into_inner(),
                Err(status) if is_retryable(status.code()) => {
                    reconnect_delay(&mut retry_attempt).await;
                    continue;
                }
                Err(status) => return Err(status.into()),
            };

            loop {
                match stream.next().await {
                    Some(Ok(response)) => match response.message {
                        Some(watch_response::Message::CurrentStatus(status))
                            if is_terminal(status.status) =>
                        {
                            return Ok(status);
                        }
                        Some(watch_response::Message::Event(event)) => {
                            resume_after_event_id = Some(event.event_id);
                            if is_terminal_event(event.event_type) {
                                let status = get_with_connection(&self.connection, task_id).await?;
                                if is_terminal(status.status) {
                                    return Ok(status);
                                }
                            }
                        }
                        _ => {}
                    },
                    Some(Err(status)) if is_retryable(status.code()) => break,
                    Some(Err(status)) => return Err(status.into()),
                    None => break,
                }
            }
            reconnect_delay(&mut retry_attempt).await;
        }
    }
}

/// Клиент для чтения, поиска и отмены задач через gRPC.
#[derive(Clone)]
pub struct TaskInspector {
    /// Канал и настройки подключения к серверу.
    connection: Connection,
}

impl TaskInspector {
    /// Создаёт inspector с собственной ссылкой на общий канал.
    pub fn new(config: ClientConfig) -> Result<Self, ClientError> {
        Ok(Self {
            connection: Connection::new(config)?,
        })
    }

    /// Возвращает текущее состояние и результат задачи.
    pub async fn get(&self, task_id: &str) -> Result<TaskStatus, ClientError> {
        get_with_connection(&self.connection, task_id).await
    }

    /// Возвращает страницу задач, соответствующих фильтру.
    pub async fn list(&self, filter: ListTasksRequest) -> Result<ListTasksResponse, ClientError> {
        self.connection
            .unary(filter, true, |mut client, request| async move {
                client.list(request).await
            })
            .await
    }

    /// Отправляет best-effort сигнал отмены активной задачи.
    pub async fn cancel(&self, task_id: &str) -> Result<CancelTaskResponse, ClientError> {
        let request = CancelTaskRequest {
            task_id: task_id.to_string(),
        };
        self.connection
            .unary(request, true, |mut client, request| async move {
                client.cancel(request).await
            })
            .await
    }
}

/// Выполняет `Get` через существующее подключение.
async fn get_with_connection(
    connection: &Connection,
    task_id: &str,
) -> Result<TaskStatus, ClientError> {
    let request = GetTaskRequest {
        task_id: task_id.to_string(),
    };
    connection
        .unary(request, true, |mut client, request| async move {
            client.get(request).await
        })
        .await
}

/// Определяет, разрешён ли retry для указанного gRPC status code.
fn is_retryable(code: Code) -> bool {
    matches!(
        code,
        Code::Unavailable | Code::DeadlineExceeded | Code::ResourceExhausted
    )
}

/// Вычисляет ограниченный exponential backoff для повторной попытки.
fn retry_delay(attempt: usize) -> Duration {
    let multiplier = 1u64 << attempt.min(5);
    Duration::from_millis((50 * multiplier).min(1_000))
}

/// Ждёт перед reconnect и увеличивает счётчик последовательных попыток.
async fn reconnect_delay(attempt: &mut usize) {
    tokio::time::sleep(retry_delay(*attempt)).await;
    *attempt = attempt.saturating_add(1);
}

/// Проверяет, соответствует ли числовой статус терминальному состоянию.
fn is_terminal(status: i32) -> bool {
    matches!(
        TaskState::try_from(status).unwrap_or(TaskState::Unspecified),
        TaskState::Succeeded | TaskState::Failed | TaskState::Archived
    )
}

/// Проверяет, означает ли событие терминальное завершение задачи.
fn is_terminal_event(event_type: i32) -> bool {
    matches!(
        TaskEventType::try_from(event_type).unwrap_or(TaskEventType::Unspecified),
        TaskEventType::Succeeded | TaskEventType::Failed
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет retry только для временных gRPC-ошибок.
    fn only_safe_status_codes_are_retried() {
        assert!(is_retryable(Code::Unavailable));
        assert!(is_retryable(Code::DeadlineExceeded));
        assert!(!is_retryable(Code::InvalidArgument));
        assert!(!is_retryable(Code::NotFound));
        assert!(!is_retryable(Code::Unauthenticated));
    }

    #[test]
    /// Проверяет преобразование gRPC statuses в типы `ClientError`.
    fn maps_typed_errors() {
        assert!(matches!(
            ClientError::from(Status::not_found("missing")),
            ClientError::NotFound(_)
        ));
        assert!(matches!(
            ClientError::from(Status::failed_precondition("terminal")),
            ClientError::Conflict(_)
        ));
        assert!(matches!(
            ClientError::from(Status::unauthenticated("token")),
            ClientError::Unauthenticated(_)
        ));
    }

    #[test]
    /// Проверяет распознавание всех терминальных состояний ожидания.
    fn terminal_states_complete_wait() {
        for status in [TaskState::Succeeded, TaskState::Failed, TaskState::Archived] {
            assert!(is_terminal(status as i32));
        }
        assert!(!is_terminal(TaskState::Running as i32));
    }

    #[test]
    /// Проверяет отклонение нулевого request timeout.
    fn rejects_invalid_client_configuration() {
        let error = TaskClient::new(ClientConfig {
            request_timeout: Duration::ZERO,
            ..Default::default()
        })
        .err()
        .unwrap();
        assert!(matches!(error, ClientError::InvalidArgument(_)));
    }

    #[tokio::test]
    /// Проверяет retry временной ошибки и наличие bearer metadata.
    async fn retries_transient_unary_calls_with_auth_metadata() {
        let connection = Connection::new(ClientConfig {
            api_token: "secret".into(),
            max_retries: 1,
            ..Default::default()
        })
        .unwrap();
        connection
            .channel
            .set(Endpoint::from_static("http://127.0.0.1:50051").connect_lazy())
            .unwrap();
        let request = EnqueueRequest {
            queue: "default".into(),
            kind: "example.echo".into(),
            payload_json: b"{}".to_vec(),
            idempotency_key: "stable-key".into(),
        };
        let mut calls = 0usize;
        let accepted = connection
            .unary(request, true, |_client, request| {
                assert_eq!(
                    request
                        .metadata()
                        .get("authorization")
                        .unwrap()
                        .to_str()
                        .unwrap(),
                    "Bearer secret"
                );
                calls += 1;
                let attempt = calls;
                async move {
                    if attempt == 1 {
                        Err(Status::unavailable("temporary"))
                    } else {
                        Ok(Response::new(TaskAccepted {
                            task_id: "task-1".into(),
                            status: TaskState::Pending as i32,
                        }))
                    }
                }
            })
            .await
            .unwrap();
        assert_eq!(accepted.task_id, "task-1");
        assert_eq!(calls, 2);
    }

    #[tokio::test]
    /// Проверяет отсутствие retry при неизвестном результате небезопасной операции.
    async fn does_not_retry_when_retry_is_not_safe() {
        let connection = Connection::new(ClientConfig::default()).unwrap();
        connection
            .channel
            .set(Endpoint::from_static("http://127.0.0.1:50051").connect_lazy())
            .unwrap();
        let request = GetTaskRequest {
            task_id: "task-1".into(),
        };
        let mut calls = 0usize;
        let result: Result<TaskStatus, ClientError> = connection
            .unary(request, false, |_client, _request| {
                calls += 1;
                async move { Err(Status::unavailable("unknown result")) }
            })
            .await;
        assert!(matches!(result, Err(ClientError::Unavailable(_))));
        assert_eq!(calls, 1);
    }
}
