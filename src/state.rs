use crate::CobsError;
use commkit::TxStatus;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CobsRxState {
    Idle,
    Receiving,
    Ready,
    Discarding,
}

/// TX and RX are independent; receiving a frame never cancels an outgoing message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CobsState {
    pub tx: TxStatus<CobsError>,
    pub rx: CobsRxState,
    /// Drain complete messages before supplying another UART packet.
    pub rx_backpressured: bool,
}

/// Sticky flags, cleared explicitly by take_events().
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CobsEvents {
    pub rx_overflow: bool,
    pub rx_malformed: bool,
    pub rx_discarded: bool,
    pub rx_backpressure: bool,
    pub tx_aborted: bool,
    /// take_error retains the first unconsumed error.
    pub errors_lost: bool,
}
