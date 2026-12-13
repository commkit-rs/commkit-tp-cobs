#![no_std]
#![doc = include_str!("../README.md")]

mod channel;
mod codec;
mod config;
mod error;
mod state;
mod transport;

pub use channel::CobsChannel;
pub use codec::{decode, decoded_len, encode, encoded_len, max_encoded_len};
pub use config::CobsConfig;
pub use error::CobsError;
pub use state::{CobsEvents, CobsRxState, CobsState};
pub use transport::{BufferedCobsTransport, CobsTransport};

/// Reusable raw (decoded) message storage, owned or borrowed by the transport.
pub type CobsMessage<const N: usize> = commkit::Bytes<N>;
