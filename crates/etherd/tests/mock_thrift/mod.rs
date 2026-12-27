//! Mock inventory service for the pilot: Thrift framed binary, written by hand with the
//! Apache `thrift` crate so it shares no encoding code with Ether. It can be slow and it
//! can fail, like a real service. Used by tests/e2e.rs and examples/mock_inventory.rs.

use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thrift::protocol::*;
use thrift::transport::{TFramedReadTransport, TFramedWriteTransport, TIoChannel, TTcpChannel};

#[derive(Clone, Default)]
pub struct Options {
    /// Each call sleeps a time picked evenly between these, in milliseconds.
    pub latency_ms: (u64, u64),
    /// This share of calls gets no reply: the connection is closed instead.
    pub error_rate: f64,
    /// Calls received, and product ids asked for.
    pub calls: Arc<AtomicU64>,
    pub keys: Arc<AtomicU64>,
    /// Connections accepted.
    pub connections: Arc<AtomicU64>,
    /// ReserveStock calls received (also counted in `calls`), and units reserved.
    pub reserves: Arc<AtomicU64>,
    pub reserved: Arc<AtomicU64>,
}

/// A number in 0..1 that differs from call to call. Good enough to spread latency.
fn random() -> f64 {
    static STATE: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
    let mut x = STATE.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    ((x ^ (x >> 31)) >> 11) as f64 / (1u64 << 53) as f64
}

/// Every product has stock except ids divisible by 7. `available` is id * 3 % 50; even ids
/// name a warehouse (which carries the region asked for). ReserveStock succeeds when the
/// quantity is at most `available`; it is counted but does not change what reads return.
fn connection(stream: TcpStream, options: &Options) -> thrift::Result<()> {
    stream.set_nodelay(true)?;
    let (r, w) = TTcpChannel::with_stream(stream).split()?;
    let mut i = TBinaryInputProtocol::new(TFramedReadTransport::new(r), true);
    let mut o = TBinaryOutputProtocol::new(TFramedWriteTransport::new(w), true);
    // A connection carries one call after another until the client closes it.
    loop {
        let msg = i.read_message_begin()?;
        let (mut ids, mut region) = (vec![], String::from("-"));
        let (mut product, mut quantity) = (0i64, 0i32);
        i.read_struct_begin()?;
        while i.read_field_begin()?.field_type != TType::Stop {
            i.read_struct_begin()?; // the single `req` argument
            loop {
                let f = i.read_field_begin()?;
                match (f.field_type, f.id) {
                    (TType::Stop, _) => break,
                    (TType::List, Some(1)) => {
                        let l = i.read_list_begin()?;
                        for _ in 0..l.size {
                            ids.push(i.read_i64()?);
                        }
                        i.read_list_end()?;
                    }
                    (TType::String, Some(2)) => region = i.read_string()?,
                    (TType::I64, Some(1)) => product = i.read_i64()?,
                    (TType::I32, Some(2)) => quantity = i.read_i32()?,
                    (t, _) => i.skip(t)?,
                }
                i.read_field_end()?;
            }
            i.read_struct_end()?;
            i.read_field_end()?;
        }
        i.read_struct_end()?;
        i.read_message_end()?;
        options.calls.fetch_add(1, Ordering::Relaxed);
        options.keys.fetch_add(ids.len() as u64, Ordering::Relaxed);
        let reserve = msg.name == "ReserveStock";
        if reserve {
            options.reserves.fetch_add(1, Ordering::Relaxed);
        }

        let (low, high) = options.latency_ms;
        std::thread::sleep(Duration::from_micros(((low as f64 + random() * (high.saturating_sub(low)) as f64) * 1000.0) as u64));
        if random() < options.error_rate {
            return Ok(()); // hang up without answering
        }

        let field = |o: &mut TBinaryOutputProtocol<_>, t, id| o.write_field_begin(&TFieldIdentifier::new("f", t, id));
        o.write_message_begin(&TMessageIdentifier::new(msg.name.clone(), TMessageType::Reply, msg.sequence_number))?;
        field(&mut o, TType::Struct, 0)?; // the result
        if reserve {
            let available = if product % 7 == 0 { 0 } else { (product * 3 % 50) as i32 };
            let ok = quantity > 0 && quantity <= available;
            if ok {
                options.reserved.fetch_add(quantity as u64, Ordering::Relaxed);
            }
            field(&mut o, TType::Bool, 1)?;
            o.write_bool(ok)?;
            field(&mut o, TType::I32, 2)?;
            o.write_i32(if ok { available - quantity } else { available })?;
            o.write_field_stop()?;
            o.write_field_stop()?;
            o.write_message_end()?;
            o.flush()?;
            continue;
        }
        let found: Vec<i64> = ids.into_iter().filter(|p| p % 7 != 0).collect();
        field(&mut o, TType::List, 1)?;
        o.write_list_begin(&TListIdentifier::new(TType::Struct, found.len() as i32))?;
        for p in found {
            field(&mut o, TType::I64, 1)?;
            o.write_i64(p)?;
            field(&mut o, TType::I32, 2)?;
            o.write_i32((p * 3 % 50) as i32)?;
            if p % 2 == 0 {
                field(&mut o, TType::String, 3)?;
                o.write_string(&format!("wh-{region}"))?;
            }
            field(&mut o, TType::Bool, 4)?;
            o.write_bool(p % 5 == 0)?;
            o.write_field_stop()?;
        }
        o.write_field_stop()?;
        o.write_field_stop()?;
        o.write_message_end()?;
        o.flush()?;
    }
}

/// Serve until the process ends: one thread per connection.
pub fn serve(listener: TcpListener, options: Options) {
    for stream in listener.incoming().flatten() {
        let options = options.clone();
        options.connections.fetch_add(1, Ordering::Relaxed);
        std::thread::spawn(move || {
            let _ = connection(stream, &options); // ends when the client hangs up
        });
    }
}
