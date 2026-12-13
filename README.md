# commkit-tp-cobs

This crate implements Consistent Overhead Byte Stuffing (COBS) for [commkit](https://github.com/commkit-rs/commkit). `CobsChannel` frames outgoing messages with a zero-byte delimiter and reassembles incoming UART packets into complete messages.
