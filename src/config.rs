use crate::CobsError;
use commkit::Duration;

/// COBS itself specifies no timers. These are optional/application delivery limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CobsConfig {
    /// Limit from offering a UART packet to physical completion.
    pub tx_timeout: Duration,
    /// Optional maximum inter-chunk gap while receiving a frame.
    /// On timeout, discard through the next zero delimiter to regain framing.
    pub rx_timeout: Option<Duration>,
}
impl Default for CobsConfig {
    fn default() -> Self {
        Self {
            tx_timeout: Duration::from_ticks(1_000_000),
            rx_timeout: None,
        }
    }
}
impl CobsConfig {
    pub fn validate(&self) -> Result<(), CobsError> {
        if self.tx_timeout.as_ticks() == 0 || self.rx_timeout.is_some_and(|d| d.as_ticks() == 0) {
            Err(CobsError::InvalidConfig)
        } else {
            Ok(())
        }
    }
}
