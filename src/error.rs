use commkit::BufferTooSmall;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CobsError {
    InvalidConfig,
    /// TX message or decoded RX message exceeds the configured message buffer.
    MessageTooLarge,
    /// Standalone codec output does not fit; output is unchanged.
    OutputTooSmall(BufferTooSmall),
    /// Empty encoded input, a zero inside an encoded body, or a truncated code block.
    MalformedFrame,
    /// An outgoing message is still active. The new message was not accepted.
    Busy,
    /// The retained UART packet has not been drained. No bytes of the new packet
    /// were accepted: keep the original packet and retry after releasing RX messages.
    RxBusy,
    TxTimeout,
    RxTimeout,
    LinkFailure,
    Aborted,
    UnexpectedCompletion,
}
