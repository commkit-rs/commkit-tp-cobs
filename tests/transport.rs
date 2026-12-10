use commkit::{ByteTransfer, Bytes, Duration, Instant, MessageBuffer, Transport, TxStatus};
use commkit_tp_cobs::{
    BufferedCobsTransport, CobsConfig, CobsError, CobsRxState, CobsTransport, encode,
};
use commkit_link_uart::UartPacket;
fn at(t: u64) -> Instant {
    Instant::from_ticks(t)
}
fn packet<const P: usize>(data: &[u8]) -> UartPacket<P> {
    UartPacket::new(data).unwrap()
}

fn roundtrips<const P: usize>() {
    for len in [0, 1, 2, 7, 63, 64, 253, 254, 255, 256, 508, 509, 1024] {
        for zeros in [false, true] {
            let mut payload = vec![0x55; len];
            if zeros {
                for i in (0..len).step_by(13) {
                    payload[i] = 0;
                }
            }
            let mut tx = CobsTransport::<1024, 0, P>::new(Default::default()).unwrap();
            let mut rx = CobsTransport::<0, 1024, P>::new(Default::default()).unwrap();
            tx.write(&payload).unwrap();
            let mut wire = Vec::new();
            for tick in 0..2000 {
                let Some(p) = tx.packet_tx(at(tick)) else {
                    break;
                };
                assert!(!p.packet.is_empty());
                assert_eq!(tx.packet_tx(at(tick)), Some(p));
                let before = tx.tx_progress();
                assert_eq!(tx.tx_status(), TxStatus::Pending);
                wire.extend_from_slice(p.packet.as_bytes());
                tx.packet_tx_done(p.token, at(tick)).unwrap();
                assert_eq!(tx.tx_progress().0, before.0 + p.packet.len());
                rx.packet_rx(p.packet, at(tick)).unwrap();
            }
            assert!(matches!(tx.tx_status(), TxStatus::Complete(_)));
            assert_eq!(rx.received(), Some(payload.as_slice()), "P={P}, len={len}");
            let mut body = vec![0; len + len / 254 + 1];
            let n = encode(&payload, &mut body).unwrap();
            assert_eq!(wire.len(), n + 1);
            assert_eq!(&wire[..n], &body[..n]);
            assert_eq!(wire[n], 0);
            assert_eq!(tx.tx_progress(), (wire.len(), wire.len()));
        }
    }
}
#[test]
fn independent_message_and_packet_capacities_roundtrip_through_code_boundaries() {
    roundtrips::<1>();
    roundtrips::<2>();
    roundtrips::<3>();
    roundtrips::<7>();
    roundtrips::<64>();
    roundtrips::<255>();
}
#[test]
fn every_input_split_is_accepted_including_inside_a_254_byte_block() {
    let mut raw = vec![7; 254];
    raw.extend([0, 9, 0]);
    let mut wire = vec![0; 300];
    let n = encode(&raw, &mut wire).unwrap();
    wire[n] = 0;
    for split in 0..=n + 1 {
        let mut rx = CobsTransport::<0, 300, 300>::new(Default::default()).unwrap();
        rx.packet_rx(packet(&wire[..split]), at(0)).unwrap();
        rx.packet_rx(packet(&wire[split..n + 1]), at(1)).unwrap();
        assert_eq!(rx.received(), Some(raw.as_slice()));
    }
}
#[test]
fn coalesced_frames_preserve_order_and_empty_messages() {
    let mut rx = CobsTransport::<0, 8, 32>::new(Default::default()).unwrap();
    rx.packet_rx(packet(&[0, 0, 2, 0x11, 0, 1, 0, 2, 0x22, 0, 0]), at(0))
        .unwrap();
    assert_eq!(rx.received(), Some(&[0x11][..]));
    assert!(!rx.can_accept_packet());
    rx.release_received();
    assert_eq!(rx.received(), Some(&[][..]));
    rx.release_received();
    assert_eq!(rx.received(), Some(&[0x22][..]));
    rx.release_received();
    assert_eq!(rx.received(), None);
    assert_eq!(rx.state().rx, CobsRxState::Idle);
}
#[test]
fn backpressure_rejects_whole_packet_and_retry_preserves_unread_data() {
    let mut rx = CobsTransport::<0, 8, 8>::new(Default::default()).unwrap();
    rx.packet_rx(packet(&[2, 1, 0]), at(0)).unwrap();
    rx.packet_rx(packet(&[2, 2, 0]), at(1)).unwrap(); // One retained UART packet.
    let next = packet(&[2, 3, 0]);
    assert_eq!(rx.packet_rx(next, at(2)), Err(CobsError::RxBusy));
    assert!(rx.take_events().rx_backpressure);
    assert_eq!(rx.take_error(), None); // Backpressure must not poison the ready message.
    assert_eq!(rx.received(), Some(&[1][..]));
    rx.release_received();
    assert_eq!(rx.received(), Some(&[2][..]));
    rx.packet_rx(next, at(3)).unwrap();
    rx.release_received();
    assert_eq!(rx.received(), Some(&[3][..]));
}
#[test]
fn malformed_and_oversized_frames_recover_at_delimiter_in_same_packet() {
    let mut rx = CobsTransport::<0, 2, 32>::new(Default::default()).unwrap();
    assert_eq!(
        rx.packet_rx(packet(&[4, 1, 0, 4, 1, 2, 3, 0, 2, 9, 0]), at(0)),
        Err(CobsError::MalformedFrame)
    );
    assert_eq!(rx.received(), Some(&[9][..]));
    assert_eq!(rx.take_error(), Some(CobsError::MalformedFrame));
    let events = rx.take_events();
    assert!(events.rx_malformed && events.rx_overflow && events.rx_discarded && events.errors_lost);
    assert_eq!(rx.take_events(), Default::default());
}
#[test]
fn implicit_zero_overflow_and_deferred_parse_errors_are_observable() {
    let mut rx = CobsTransport::<0, 1, 16>::new(Default::default()).unwrap();
    rx.packet_rx(packet(&[2, 9, 0, 2, 1, 1, 0, 1, 0]), at(0))
        .unwrap();
    assert_eq!(rx.received(), Some(&[9][..]));
    rx.release_received(); // Overflow happens while pumping the retained tail.
    assert_eq!(rx.take_error(), Some(CobsError::MessageTooLarge));
    assert!(rx.take_events().rx_overflow);
    assert_eq!(rx.received(), Some(&[][..]));
}
#[test]
fn static_buffers_are_used_in_place_without_encoded_message_storage() {
    fn bind(
        tx: &'static mut Bytes<256>,
        rx: &'static mut Bytes<8>,
    ) -> BufferedCobsTransport<&'static mut Bytes<256>, &'static mut Bytes<8>, 4> {
        BufferedCobsTransport::with_buffers(Default::default(), tx, rx).unwrap()
    }
    let tx = Box::leak(Box::new(Bytes::empty()));
    let rx = Box::leak(Box::new(Bytes::empty()));
    let tx_ptr = tx.storage_mut().as_ptr();
    let rx_ptr = rx.storage_mut().as_ptr();
    let mut t = bind(tx, rx);
    assert_eq!(t.tx_message_mut().unwrap().storage_mut().as_ptr(), tx_ptr);
    t.tx_message_mut().unwrap().replace(&[1; 100]).unwrap();
    t.start_tx().unwrap();
    assert!(t.tx_message_mut().is_err());
    t.packet_rx(packet(&[2, 9, 0]), at(0)).unwrap();
    assert_eq!(t.received().unwrap().as_ptr(), rx_ptr);
    assert_eq!(t.tx_status(), TxStatus::Pending);
    let (tx, rx) = t.release();
    assert_eq!(tx.as_bytes(), &[1; 100]);
    assert_eq!(rx.as_bytes(), &[9]);
}
#[test]
fn busy_and_oversized_writes_are_atomic_and_completion_includes_delimiter() {
    let mut t = CobsTransport::<2, 2, 1>::new(Default::default()).unwrap();
    assert_eq!(t.write(&[1, 2, 3]), Err(CobsError::MessageTooLarge));
    t.write(&[9]).unwrap();
    assert_eq!(t.write(&[7]), Err(CobsError::Busy));
    for (tick, byte) in [2, 9, 0].into_iter().enumerate() {
        let p = t.packet_tx(at(tick as u64)).unwrap();
        assert_eq!(p.packet.as_bytes(), &[byte]);
        assert_eq!(t.tx_status(), TxStatus::Pending);
        t.packet_tx_done(p.token, at(tick as u64)).unwrap();
    }
    assert_eq!(t.tx_status(), TxStatus::Complete(at(2)));
    assert!(t.packet_tx(at(3)).is_none());
}
#[test]
fn timeout_failure_cancel_and_stale_completion_resynchronize_next_tx() {
    let config = CobsConfig {
        tx_timeout: Duration::from_ticks(10),
        ..Default::default()
    };
    let mut t = CobsTransport::<8, 8, 2>::new(config).unwrap();
    t.write(&[1, 2, 3]).unwrap();
    let old = t.packet_tx(at(0)).unwrap();
    assert_eq!(t.next_deadline(), Some(at(10)));
    t.poll(at(10));
    assert_eq!(t.tx_status(), TxStatus::Failed(CobsError::TxTimeout));
    assert!(t.take_events().tx_aborted);
    t.write(&[9]).unwrap();
    assert_eq!(t.take_error(), None);
    let new = t.packet_tx(at(11)).unwrap();
    assert_eq!(new.packet.as_bytes(), &[0, 2]); // Flush previous partial frame first.
    assert_eq!(
        t.packet_tx_done(old.token, at(12)),
        Err(CobsError::UnexpectedCompletion)
    );
    assert_eq!(t.packet_tx(at(12)), Some(new));
    t.packet_tx_failed(new.token, CobsError::LinkFailure)
        .unwrap();
    assert_eq!(t.tx_status(), TxStatus::Failed(CobsError::LinkFailure));
    t.write(&[]).unwrap();
    let pending = t.packet_tx(at(13)).unwrap();
    t.cancel_tx();
    assert_eq!(
        t.packet_tx_done(pending.token, at(14)),
        Err(CobsError::UnexpectedCompletion)
    );
    assert_eq!(t.tx_status(), TxStatus::Failed(CobsError::Aborted));
}
#[test]
fn rx_timeout_and_link_error_discard_partial_frames_but_preserve_ready_messages() {
    let config = CobsConfig {
        rx_timeout: Some(Duration::from_ticks(10)),
        ..Default::default()
    };
    let mut t = CobsTransport::<8, 8, 16>::new(config).unwrap();
    t.packet_rx(packet(&[4, 1]), at(0)).unwrap();
    assert_eq!(t.next_deadline(), Some(at(10)));
    t.poll(at(10));
    assert_eq!(t.take_error(), Some(CobsError::RxTimeout));
    assert_eq!(t.state().rx, CobsRxState::Discarding);
    t.packet_rx(packet(&[2, 3, 0, 2, 9, 0]), at(11)).unwrap();
    assert_eq!(t.received(), Some(&[9][..]));
    t.poll(at(100));
    assert_eq!(t.received(), Some(&[9][..])); // No timeout for a complete message.
    t.packet_rx(packet(&[2, 8, 0]), at(101)).unwrap();
    t.rx_link_error();
    assert_eq!(t.take_error(), Some(CobsError::LinkFailure));
    assert_eq!(t.received(), Some(&[9][..]));
    t.release_received();
    t.packet_rx(packet(&[0, 2, 7, 0]), at(102)).unwrap();
    assert_eq!(t.received(), Some(&[7][..]));
}
#[test]
fn full_duplex_rx_does_not_cancel_tx_and_reset_invalidates_tokens() {
    let mut t = CobsTransport::<8, 8, 4>::new(Default::default()).unwrap();
    t.write(&[1; 8]).unwrap();
    let p = t.packet_tx(at(0)).unwrap();
    t.packet_rx(packet(&[2, 9, 0]), at(1)).unwrap();
    assert_eq!(t.tx_status(), TxStatus::Pending);
    assert_eq!(t.received(), Some(&[9][..]));
    t.reset();
    assert_eq!(t.received(), None);
    assert_eq!(
        t.packet_tx_done(p.token, at(2)),
        Err(CobsError::UnexpectedCompletion)
    );
    t.packet_rx(packet(&[0, 2, 8, 0]), at(3)).unwrap();
    assert_eq!(t.received(), Some(&[8][..]));
}
#[test]
fn rejects_invalid_configuration_and_zero_packet_capacity_without_panics() {
    assert!(CobsTransport::<0, 0, 0>::new(Default::default()).is_err());
    assert!(
        CobsTransport::<0, 0, 1>::new(CobsConfig {
            tx_timeout: Duration::from_ticks(0),
            rx_timeout: None
        })
        .is_err()
    );
    assert!(
        CobsTransport::<0, 0, 1>::new(CobsConfig {
            rx_timeout: Some(Duration::from_ticks(0)),
            ..Default::default()
        })
        .is_err()
    );
    let mut t = CobsTransport::<0, 0, 2>::new(Default::default()).unwrap();
    t.write(&[]).unwrap();
    assert_eq!(t.packet_tx(at(0)).unwrap().packet.as_bytes(), &[1, 0]);
    t.packet_rx(packet(&[1, 0]), at(1)).unwrap();
    assert_eq!(t.received(), Some(&[][..]));
}
