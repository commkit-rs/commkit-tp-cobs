use commkit::{Instant, Transport};
use commkit_tp_cobs::{CobsError, CobsTransport};
use commkit_diag::{DiagnosticChannel, TransportChannel, TransportChannelError};
use commkit_link_uart::UartPacket;

#[test]
fn diagnostic_adapter_preserves_short_reads_and_drains_queued_messages() {
    let mut transport = CobsTransport::<2, 4, 16>::new(Default::default()).unwrap();
    transport
        .packet_rx(
            UartPacket::new(&[3, 8, 9, 0, 1, 0]).unwrap(),
            Instant::from_ticks(0),
        )
        .unwrap();
    let mut channel = TransportChannel::new(&mut transport);
    let mut short = [0xaa];
    assert_eq!(
        channel.poll_receive(&mut short),
        Err(TransportChannelError::MessageTooLong)
    );
    assert_eq!(short, [0xaa]);
    let mut output = [0; 4];
    assert_eq!(channel.poll_receive(&mut output).unwrap().unwrap().len, 2);
    assert_eq!(&output[..2], &[8, 9]);
    assert_eq!(channel.poll_receive(&mut output).unwrap().unwrap().len, 0);
    assert!(channel.poll_receive(&mut output).unwrap().is_none());
    assert_eq!(
        channel.send(&(), &[1, 2, 3]),
        Err(TransportChannelError::MessageTooLong)
    );
    channel.send(&(), &[1, 2]).unwrap();
}

#[test]
fn diagnostic_adapter_reports_physical_completion_and_async_failure() {
    let mut transport = CobsTransport::<8, 8, 2>::new(Default::default()).unwrap();
    let now = Instant::from_ticks(0);
    TransportChannel::new(&mut transport)
        .send(&(), &[9])
        .unwrap();
    let first = transport.packet_tx(now).unwrap();
    transport.packet_tx_done(first.token, now).unwrap();
    assert_eq!(
        TransportChannel::new(&mut transport).poll_transmit(now),
        Ok(None)
    );
    let last = transport.packet_tx(now).unwrap();
    let completed = Instant::from_ticks(5);
    transport.packet_tx_done(last.token, completed).unwrap();
    assert_eq!(
        TransportChannel::new(&mut transport).poll_transmit(completed),
        Ok(Some(completed))
    );
    TransportChannel::new(&mut transport)
        .send(&(), &[7])
        .unwrap();
    let pending = transport.packet_tx(completed).unwrap();
    transport
        .packet_tx_failed(pending.token, CobsError::LinkFailure)
        .unwrap();
    assert_eq!(
        TransportChannel::new(&mut transport).poll_transmit(completed),
        Err(TransportChannelError::Transport(CobsError::LinkFailure))
    );
}

#[test]
fn starting_new_tx_does_not_hide_an_unrelated_rx_error() {
    let mut transport = CobsTransport::<8, 8>::new(Default::default()).unwrap();
    transport
        .packet_rx(UartPacket::new(&[3, 9, 0]).unwrap(), Instant::from_ticks(0))
        .unwrap_err();
    TransportChannel::new(&mut transport)
        .send(&(), &[7])
        .unwrap();
    assert_eq!(
        TransportChannel::new(&mut transport).poll_receive(&mut [0; 8]),
        Err(TransportChannelError::Transport(CobsError::MalformedFrame))
    );
}
