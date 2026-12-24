use std::str::FromStr;
use std::time::Duration;

/// Длительность в формате `500ms`, `60s`, `5m`, `1h` или секундах (`60`).
#[derive(Debug, Clone, Copy)]
pub struct EnvDuration(
    /// Значение длительности стандартной библиотеки.
    pub Duration,
);

impl FromStr for EnvDuration {
    type Err = String;

    /// Разбирает длительность с суффиксом `ms`, `s`, `m`, `h` или без него.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let invalid = || format!("invalid duration: {value}");
        if let Some(milliseconds) = value.strip_suffix("ms") {
            return milliseconds
                .parse::<u64>()
                .map(Duration::from_millis)
                .map(Self)
                .map_err(|_| invalid());
        }
        let (number, multiplier) = match value.as_bytes().last() {
            Some(b's') => (&value[..value.len() - 1], 1),
            Some(b'm') => (&value[..value.len() - 1], 60),
            Some(b'h') => (&value[..value.len() - 1], 60 * 60),
            _ => (value, 1),
        };
        number
            .parse::<u64>()
            .ok()
            .and_then(|number| number.checked_mul(multiplier))
            .map(Duration::from_secs)
            .map(Self)
            .ok_or_else(invalid)
    }
}
