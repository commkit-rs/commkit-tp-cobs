use commkit::{Instant, Transport};
use commkit_tp_cobs::CobsTransport;
use commkit_diag::TransportChannel;
use commkit_diag_iso_14229_1::services::{
    x36_TransferData, x36_TransferDataRequest, x36_TransferDataResponse,
};
use commkit_diag_iso_14229_1::*;

struct Transfer;
impl UdsRequestHandler<usize, ()> for Transfer {
    type Service = x36_TransferData;
    fn request_handle<'c>(
        &self,
        context: &'c mut usize,
        _: &UdsRequestContext<'_, ()>,
        request: x36_TransferDataRequest<'_>,
    ) -> HandlerResult<x36_TransferDataResponse<'c>> {
        let data = request.transfer_request_parameter_record;
        assert_eq!(data.len(), 600);
        assert_eq!((data[5], data[260], data[599]), (0, 0, 0));
        assert_eq!(data[100], 0x55);
        *context += data.len();
        HandlerResult::Positive(x36_TransferDataResponse {
            block_sequence_counter: request.block_sequence_counter,
            transfer_response_parameter_record: &[],
        })
    }
}

#[test]
fn uds_exchange_over_cobs_starts_p2_after_delimiter_completion() {
    let mut tester = CobsTransport::<1024, 8, 7>::new(Default::default()).unwrap();
    let mut ecu = CobsTransport::<8, 1024, 7>::new(Default::default()).unwrap();
    let mut client = UdsClient::new(Default::default());
    let table = [&Transfer as &(dyn UdsServerEntry<usize, ()> + Sync)];
    let server = UdsServerChannel::new(&table, ());
    let mut data = [0x55; 600];
    data[5] = 0;
    data[260] = 0;
    data[599] = 0;
    let request = x36_TransferDataRequest {
        block_sequence_counter: 3,
        transfer_request_parameter_record: &data,
    };
    let mut exchange = client
        .start::<x36_TransferData, _>(
            Instant::from_ticks(0),
            request,
            &mut TransportChannel::new(&mut tester),
            &(),
            (),
            &mut [0; 1024],
        )
        .unwrap();
    let mut context = 0;
    let mut complete = false;
    for tick in 0..150 {
        let now = Instant::from_ticks(tick * 10_000);
        if let Some(packet) = tester.packet_tx(now) {
            tester.packet_tx_done(packet.token, now).unwrap();
            ecu.packet_rx(packet.packet, now).unwrap();
        }
        if let Some(packet) = ecu.packet_tx(now) {
            ecu.packet_tx_done(packet.token, now).unwrap();
            tester.packet_rx(packet.packet, now).unwrap();
        }
        server
            .poll(
                &mut context,
                &mut TransportChannel::new(&mut ecu),
                &mut [0; 1024],
                &mut [0; 8],
                |()| Some(((), false)),
            )
            .unwrap();
        match exchange.poll(now, &mut TransportChannel::new(&mut tester), &mut [0; 8]) {
            Some(UdsExchangeEvent::Waiting) => {}
            Some(UdsExchangeEvent::Complete(Ok(UdsResponse::Positive(response)))) => {
                assert_eq!(response.block_sequence_counter, 3);
                assert!(tick * 10_000 > 150_000);
                complete = true;
                break;
            }
            other => panic!("unexpected exchange result: {other:?}"),
        }
    }
    assert!(complete);
    assert_eq!(context, 600);
}
