use crate::codec::Encoder;
use crate::{CobsConfig, CobsError, CobsEvents, CobsRxState, CobsState, encoded_len};
use commkit::{
    ByteTransfer, Bytes, Instant, MessageBuffer, PendingPacket, Transport, TxStatus, TxToken,
};
use commkit_link_uart::UartPacket;

/// Own two raw message buffers. PACKET is the UART chunk capacity, not message capacity.
pub type CobsTransport<const TX: usize, const RX: usize, const PACKET: usize = 64> =
    BufferedCobsTransport<Bytes<TX>, Bytes<RX>, PACKET>;

#[derive(Clone, Copy)]
struct TxCursor {
    encoder: Encoder,
    sync_prefix: bool,
    delimiter_sent: bool,
}
impl TxCursor {
    fn new(sync_prefix: bool) -> Self {
        Self {
            encoder: Encoder::new(),
            sync_prefix,
            delimiter_sent: false,
        }
    }
    fn next(&mut self, payload: &[u8]) -> Option<u8> {
        if self.sync_prefix {
            self.sync_prefix = false;
            return Some(0);
        }
        if let Some(byte) = self.encoder.next(payload) {
            return Some(byte);
        }
        if !self.delimiter_sent {
            self.delimiter_sent = true;
            return Some(0);
        }
        None
    }
}
#[derive(Clone, Copy)]
struct Prepared<const P: usize> {
    output: PendingPacket<UartPacket<P>>,
    after: TxCursor,
    deadline: Instant,
}
struct Input<const P: usize> {
    packet: UartPacket<P>,
    cursor: usize,
    received_at: Instant,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum ErrorSource {
    Tx,
    Rx,
}

/// Zero-delimited COBS with independent TX/RX state and caller-owned message storage.
/// Uses only the raw message buffers plus one prepared TX packet and one retained
/// RX packet. An unread message is never overwritten.
pub struct BufferedCobsTransport<TX: MessageBuffer, RX: MessageBuffer, const PACKET: usize = 64> {
    config: CobsConfig,
    tx: TX,
    rx: RX,
    tx_status: TxStatus<CobsError>,
    tx_cursor: TxCursor,
    tx_sent: usize,
    tx_total: usize,
    needs_sync: bool,
    prepared: Option<Prepared<PACKET>>,
    next_token: u64,
    input: Option<Input<PACKET>>,
    rx_ready: bool,
    rx_started: bool,
    rx_remaining: u8,
    rx_insert_zero: bool,
    rx_discarding: bool,
    rx_deadline: Option<Instant>,
    error: Option<(CobsError, ErrorSource)>,
    events: CobsEvents,
}
impl<const TX: usize, const RX: usize, const P: usize>
    BufferedCobsTransport<Bytes<TX>, Bytes<RX>, P>
{
    pub fn new(config: CobsConfig) -> Result<Self, CobsError> {
        Self::with_buffers(config, Bytes::empty(), Bytes::empty())
    }
}
impl<TX: MessageBuffer, RX: MessageBuffer, const P: usize> BufferedCobsTransport<TX, RX, P> {
    /// Borrow static messages or own buffers. Clears their initial lengths.
    /// P must be nonzero; TX/RX capacity zero still supports empty messages.
    pub fn with_buffers(config: CobsConfig, mut tx: TX, mut rx: RX) -> Result<Self, CobsError> {
        config.validate()?;
        if P == 0 {
            return Err(CobsError::InvalidConfig);
        }
        tx.clear();
        rx.clear();
        Ok(Self {
            config,
            tx,
            rx,
            tx_status: TxStatus::Idle,
            tx_cursor: TxCursor::new(false),
            tx_sent: 0,
            tx_total: 0,
            needs_sync: false,
            prepared: None,
            next_token: 0,
            input: None,
            rx_ready: false,
            rx_started: false,
            rx_remaining: 0,
            rx_insert_zero: false,
            rx_discarding: false,
            rx_deadline: None,
            error: None,
            events: CobsEvents::default(),
        })
    }
    pub fn config(&self) -> &CobsConfig {
        &self.config
    }
    pub fn release(self) -> (TX, RX) {
        (self.tx, self.rx)
    }
    pub fn take_events(&mut self) -> CobsEvents {
        core::mem::take(&mut self.events)
    }
    pub fn state(&self) -> CobsState {
        CobsState {
            tx: self.tx_status,
            rx: if self.rx_ready {
                CobsRxState::Ready
            } else if self.rx_discarding {
                CobsRxState::Discarding
            } else if self.rx_started {
                CobsRxState::Receiving
            } else {
                CobsRxState::Idle
            },
            rx_backpressured: self.input.is_some(),
        }
    }
    pub fn rx_capacity(&self) -> usize {
        self.rx.capacity()
    }
    /// Confirmed wire bytes / total wire bytes, including delimiters and any recovery prefix.
    pub fn tx_progress(&self) -> (usize, usize) {
        (self.tx_sent, self.tx_total)
    }
    pub fn can_accept_packet(&self) -> bool {
        self.input.is_none()
    }
    /// Encode directly into reusable TX storage, set its length, then call start_tx.
    pub fn tx_message_mut(&mut self) -> Result<&mut TX, CobsError> {
        if matches!(self.tx_status, TxStatus::Pending) {
            Err(CobsError::Busy)
        } else {
            Ok(&mut self.tx)
        }
    }
    pub fn start_tx(&mut self) -> Result<(), CobsError> {
        if matches!(self.tx_status, TxStatus::Pending) {
            return Err(CobsError::Busy);
        }
        // A newly accepted TX acknowledges its previous failure, not an unrelated RX error.
        if self
            .error
            .is_some_and(|(_, source)| source == ErrorSource::Tx)
        {
            self.error = None;
        }
        self.tx_cursor = TxCursor::new(self.needs_sync);
        self.tx_sent = 0;
        self.tx_total = encoded_len(self.tx.as_bytes()) + 1 + usize::from(self.needs_sync);
        self.tx_status = TxStatus::Pending;
        Ok(())
    }
    /// Cancel outgoing work; the next message starts with a resynchronizing zero.
    /// The wiring must also stop/cancel any obsolete hardware transmission.
    pub fn cancel_tx(&mut self) {
        if matches!(self.tx_status, TxStatus::Pending) {
            self.abort_tx(CobsError::Aborted);
        }
    }
    /// Notify byte loss/framing errors from the UART. Keep an already completed
    /// message, drop queued/partial data, and discard through the next delimiter.
    pub fn rx_link_error(&mut self) {
        if !self.rx_ready {
            self.rx.clear();
        }
        self.input = None;
        self.reset_decoder();
        self.rx_discarding = true;
        self.events.rx_discarded = true;
        self.record_error(CobsError::LinkFailure, ErrorSource::Rx);
    }
    /// Cancel TX and drop all RX work. RX now requires a delimiter to regain framing.
    /// Tokens are not reset, so late hardware completions cannot advance new work.
    pub fn reset(&mut self) {
        self.cancel_tx();
        if !matches!(self.tx_status, TxStatus::Failed(_)) {
            self.tx_status = TxStatus::Idle;
        }
        if self.rx_ready || self.rx_started || self.input.is_some() {
            self.events.rx_discarded = true;
        }
        self.tx.clear();
        self.rx.clear();
        self.rx_ready = false;
        self.input = None;
        self.reset_decoder();
        self.rx_discarding = true;
    }
    fn reset_decoder(&mut self) {
        self.rx_started = false;
        self.rx_remaining = 0;
        self.rx_insert_zero = false;
        self.rx_discarding = false;
        self.rx_deadline = None;
    }
    fn record_error(&mut self, error: CobsError, source: ErrorSource) {
        if self.error.is_none() {
            self.error = Some((error, source));
        } else {
            self.events.errors_lost = true;
        }
    }
    fn abort_tx(&mut self, error: CobsError) {
        self.tx_status = TxStatus::Failed(error);
        self.prepared = None;
        self.needs_sync = true;
        self.events.tx_aborted = true;
        self.record_error(error, ErrorSource::Tx);
    }
    fn append_rx(&mut self, byte: u8) -> Result<(), CobsError> {
        let len = self.rx.len();
        if len == self.rx.capacity() {
            self.events.rx_overflow = true;
            self.events.rx_discarded = true;
            self.rx.clear();
            self.reset_decoder();
            self.rx_discarding = true;
            return Err(CobsError::MessageTooLarge);
        }
        self.rx.storage_mut()[len] = byte;
        self.rx
            .set_len(len + 1)
            .map_err(|_| CobsError::MessageTooLarge)
    }
    fn receive_byte(&mut self, byte: u8, now: Instant) -> Result<(), CobsError> {
        if self.rx_discarding {
            if byte == 0 {
                self.reset_decoder();
            }
            return Ok(());
        }
        if byte == 0 {
            if !self.rx_started {
                return Ok(());
            } // Delimiter noise is not an empty message.
            if self.rx_remaining != 0 {
                self.rx.clear();
                self.reset_decoder();
                self.events.rx_malformed = true;
                self.events.rx_discarded = true;
                return Err(CobsError::MalformedFrame);
            }
            self.reset_decoder();
            self.rx_ready = true;
            return Ok(());
        }
        if !self.rx_started {
            self.rx.clear();
            self.rx_started = true;
        }
        if self.rx_remaining != 0 {
            self.append_rx(byte)?;
            self.rx_remaining -= 1;
        } else {
            if self.rx_insert_zero {
                self.append_rx(0)?;
            }
            self.rx_remaining = byte - 1;
            self.rx_insert_zero = byte != 255;
        }
        self.rx_deadline = self.config.rx_timeout.map(|timeout| now + timeout);
        Ok(())
    }
    /// Consume as much retained input as possible. Continue past bad frames to the
    /// next delimiter, but stop before overwriting a completed message.
    fn pump_rx(&mut self) -> Result<(), CobsError> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let mut first_error = None;
        while !self.rx_ready && input.cursor < input.packet.len() {
            let byte = input.packet.as_bytes()[input.cursor];
            input.cursor += 1;
            if let Err(error) = self.receive_byte(byte, input.received_at) {
                self.record_error(error, ErrorSource::Rx);
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        if input.cursor < input.packet.len() {
            self.input = Some(input);
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}
impl<TX: MessageBuffer, RX: MessageBuffer, const P: usize> Transport
    for BufferedCobsTransport<TX, RX, P>
{
    type Packet = UartPacket<P>;
    type Error = CobsError;
    type State = CobsState;

    /// RxBusy rejects the whole packet; all other results consume it. Parse errors
    /// can coexist with a subsequent valid frame in the same accepted packet.
    fn packet_rx(&mut self, packet: Self::Packet, now: Instant) -> Result<(), CobsError> {
        self.poll(now);
        if packet.is_empty() {
            return Ok(());
        }
        if self.input.is_some() {
            self.events.rx_backpressure = true;
            return Err(CobsError::RxBusy);
        }
        self.input = Some(Input {
            packet,
            cursor: 0,
            received_at: now,
        });
        self.pump_rx()
    }
    fn packet_tx(&mut self, now: Instant) -> Option<PendingPacket<Self::Packet>> {
        self.poll(now);
        if let Some(prepared) = self.prepared {
            return Some(prepared.output);
        }
        if !matches!(self.tx_status, TxStatus::Pending) {
            return None;
        }
        let mut after = self.tx_cursor;
        let mut packet = UartPacket::empty();
        while !packet.is_full() {
            let Some(byte) = after.next(self.tx.as_bytes()) else {
                break;
            };
            packet.push(byte);
        }
        let output = PendingPacket {
            token: TxToken(self.next_token),
            packet,
        };
        self.next_token = self.next_token.wrapping_add(1);
        self.prepared = Some(Prepared {
            output,
            after,
            deadline: now + self.config.tx_timeout,
        });
        Some(output)
    }
    fn packet_tx_done(&mut self, token: TxToken, now: Instant) -> Result<(), CobsError> {
        self.poll(now);
        let prepared = self
            .prepared
            .filter(|p| p.output.token == token)
            .ok_or(CobsError::UnexpectedCompletion)?;
        self.prepared = None;
        self.tx_cursor = prepared.after;
        self.tx_sent += prepared.output.packet.len();
        self.needs_sync = self.tx_cursor.sync_prefix;
        if self.tx_cursor.delimiter_sent {
            self.tx_status = TxStatus::Complete(now);
        }
        Ok(())
    }
    fn packet_tx_failed(&mut self, token: TxToken, error: CobsError) -> Result<(), CobsError> {
        if !self.prepared.is_some_and(|p| p.output.token == token) {
            return Err(CobsError::UnexpectedCompletion);
        }
        self.abort_tx(error);
        Ok(())
    }
    fn write(&mut self, payload: &[u8]) -> Result<(), CobsError> {
        if matches!(self.tx_status, TxStatus::Pending) {
            return Err(CobsError::Busy);
        }
        self.tx
            .replace(payload)
            .map_err(|_| CobsError::MessageTooLarge)?;
        self.start_tx()
    }
    fn tx_capacity(&self) -> usize {
        self.tx.capacity()
    }
    fn tx_status(&self) -> TxStatus<CobsError> {
        self.tx_status
    }
    fn received(&self) -> Option<&[u8]> {
        self.rx_ready.then(|| self.rx.as_bytes())
    }
    fn release_received(&mut self) {
        if !self.rx_ready {
            return;
        }
        self.rx_ready = false;
        self.rx.clear();
        // Errors encountered in queued bytes remain observable via take_error.
        let _ = self.pump_rx();
    }
    fn take_error(&mut self) -> Option<CobsError> {
        self.error.take().map(|(error, _)| error)
    }
    fn poll(&mut self, now: Instant) -> CobsState {
        if self.prepared.is_some_and(|p| now >= p.deadline) {
            self.abort_tx(CobsError::TxTimeout);
        }
        if self.rx_deadline.is_some_and(|deadline| now >= deadline) {
            self.rx.clear();
            self.reset_decoder();
            self.rx_discarding = true;
            self.events.rx_discarded = true;
            self.record_error(CobsError::RxTimeout, ErrorSource::Rx);
        }
        self.state()
    }
    fn next_deadline(&self) -> Option<Instant> {
        [self.prepared.map(|p| p.deadline), self.rx_deadline]
            .into_iter()
            .flatten()
            .min()
    }
}
