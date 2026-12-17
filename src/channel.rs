use crate::{BufferedCobsTransport, CobsConfig, CobsError};
use commkit::{
    Instant, MessageBuffer, MessageChannel, Received, Transport, TransportChannel,
    TransportChannelError, TxStatus, TxToken,
};
use commkit_link_uart::{TrackedUart, UartError, UartPacket};

enum Output {
    Idle,
    Sending(TxToken),
    Draining,
    DrainFailed,
}

/// A polled UART channel with one outstanding response.
/// A caller buffer too small for a received frame discards that frame.
pub struct CobsChannel<L, TX: MessageBuffer, RX: MessageBuffer, const P: usize> {
    link: L,
    transport: BufferedCobsTransport<TX, RX, P>,
    output: Output,
}

impl<L, TX: MessageBuffer, RX: MessageBuffer, const P: usize> CobsChannel<L, TX, RX, P>
where
    L: TrackedUart<Packet = UartPacket<P>>,
{
    pub fn new(link: L, tx: TX, rx: RX, config: CobsConfig) -> Result<Self, CobsError> {
        Ok(Self {
            link,
            transport: BufferedCobsTransport::with_buffers(config, tx, rx)?,
            output: Output::Idle,
        })
    }

    /// Recover ownership after a persistent driver fault. Reset or drain the
    /// physical UART before reusing it. A failed drain may have left bytes queued.
    pub fn into_parts(self) -> (L, TX, RX) {
        let (tx, rx) = self.transport.release();
        (self.link, tx, rx)
    }

    pub fn tx_idle(&self) -> bool {
        matches!(self.output, Output::Idle)
            && !matches!(self.transport.tx_status(), TxStatus::Pending)
    }

    pub fn is_idle(&self) -> bool {
        self.tx_idle() && self.transport.received().is_none()
    }

    /// Allows a rate transition after TX drains even if another frame has arrived.
    pub fn tx_idle_link(&mut self) -> Option<&mut L> {
        self.tx_idle().then_some(&mut self.link)
    }

    pub fn idle_link(&mut self) -> Option<&mut L> {
        self.is_idle().then_some(&mut self.link)
    }

    pub fn poll(&mut self, now: Instant) {
        self.transport.poll(now);
        if !self.tx_idle() {
            self.advance_tx(now);
        }
        // Drain bursts without starving the caller's other channels and timers.
        for _ in 0..16 {
            if !self.transport.can_accept_packet() {
                break;
            }
            match self.link.recv() {
                Ok(Some(packet)) => {
                    // Decode errors stay latched until the next receive poll.
                    let _ = self.transport.packet_rx(packet, now);
                }
                Ok(None) => break,
                Err(_) => {
                    self.transport.rx_link_error();
                    break;
                }
            }
        }
    }

    fn advance_tx(&mut self, now: Instant) {
        if let Output::Sending(token) = self.output {
            self.output = if !matches!(self.transport.tx_status(), TxStatus::Pending) {
                self.link.cancel_tx();
                Output::Draining
            } else {
                match self.link.poll_tx() {
                    Ok(false) => return,
                    Ok(true) => {
                        let _ = self.transport.packet_tx_done(token, now);
                        Output::Idle
                    }
                    Err(_) => {
                        self.link.cancel_tx();
                        let _ = self
                            .transport
                            .packet_tx_failed(token, CobsError::LinkFailure);
                        Output::Draining
                    }
                }
            };
        }
        if matches!(self.output, Output::Draining | Output::DrainFailed) {
            self.output = match self.link.poll_drain() {
                Ok(true) => Output::Idle,
                Ok(false) => Output::Draining,
                Err(_) => Output::DrainFailed,
            };
            return;
        }
        if let Some(pending) = self.transport.packet_tx(now) {
            match self.link.send(&pending.packet) {
                Ok(()) => self.output = Output::Sending(pending.token),
                Err(UartError::TxBusy) => {}
                Err(_) => {
                    let _ = self
                        .transport
                        .packet_tx_failed(pending.token, CobsError::LinkFailure);
                }
            }
        }
    }
}

impl<L, TX: MessageBuffer, RX: MessageBuffer, const P: usize> MessageChannel
    for CobsChannel<L, TX, RX, P>
where
    L: TrackedUart<Packet = UartPacket<P>>,
{
    type RxMetadata = ();
    type TxMetadata = ();
    type Error = TransportChannelError<CobsError>;

    fn link_control(&mut self) -> Option<&mut dyn commkit::LinkControl> {
        self.tx_idle_link()?.link_control()
    }

    fn poll_receive(&mut self, buffer: &mut [u8]) -> Result<Option<Received<()>>, Self::Error> {
        if matches!(self.output, Output::DrainFailed) {
            return Err(TransportChannelError::Transport(CobsError::LinkFailure));
        }
        if !self.tx_idle() {
            return match self.transport.take_error() {
                Some(error) => Err(TransportChannelError::Transport(error)),
                None => Ok(None),
            };
        }
        TransportChannel::new(&mut self.transport).poll_receive_or_discard(buffer)
    }

    fn send(&mut self, _: &(), bytes: &[u8]) -> Result<(), Self::Error> {
        if matches!(self.output, Output::DrainFailed) {
            return Err(TransportChannelError::Transport(CobsError::LinkFailure));
        }
        if !self.tx_idle() {
            return Err(TransportChannelError::Transport(CobsError::Busy));
        }
        TransportChannel::new(&mut self.transport).send(&(), bytes)
    }

    fn poll_transmit(&mut self, now: Instant) -> Result<Option<Instant>, Self::Error> {
        TransportChannel::new(&mut self.transport).poll_transmit(now)
    }
}
