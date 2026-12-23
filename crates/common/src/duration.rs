use std::str::FromStr;
use std::time::Duration;

/// Длительность в формате `60s` или просто в секундах (`60`).
#[derive(Debug, Clone, Copy)]
pub struct EnvDuration(pub Duration);

impl FromStr for EnvDuration {
    type Err = String;

    /// Парсит строку вида `60s` или `60` в длительность в секундах.
    ///
    /// Возвращает ошибку с текстом исходного значения, если строка не
    /// является неотрицательным целым числом секунд.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let seconds = value
            .trim_end_matches('s')
            .parse::<u64>()
            .map_err(|_| format!("invalid duration: {value}"))?;
        Ok(Self(Duration::from_secs(seconds)))
    }
}
