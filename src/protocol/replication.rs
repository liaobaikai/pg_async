use bytes::{Buf, Bytes};

use crate::error::{PgWireError, Result};
use crate::lsn::Lsn;

/// Replication protocol CopyData message types.
///
/// During logical replication streaming, PostgreSQL sends data wrapped in CopyData
/// messages. This enum represents the two primary message types:
/// - `XLogData`: Contains actual WAL data (transaction changes)
/// - `KeepAlive`: Server heartbeat, optionally requesting client response
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationCopyData {
    /// WAL data message containing transaction changes.
    XLogData {
        /// WAL position where this data starts
        wal_start: Lsn,
        /// Current WAL end position on server (may be 0 for in-transaction messages)
        wal_end: Lsn,
        /// Server timestamp in microseconds since 2000-01-01
        server_time_micros: i64,
        /// The actual pgoutput/wal2json/etc. payload
        data: Bytes,
    },
    /// Server heartbeat message.
    KeepAlive {
        /// Current WAL end position on server
        wal_end: Lsn,
        /// Server timestamp in microseconds since 2000-01-01
        server_time_micros: i64,
        /// If true, server expects StandbyStatusUpdate reply
        reply_requested: bool,
    },
}

impl ReplicationCopyData {
    /// Returns true if this is an XLogData message
    #[inline]
    pub fn is_xlog_data(&self) -> bool {
        matches!(self, ReplicationCopyData::XLogData { .. })
    }

    /// Returns true if this is a KeepAlive message
    #[inline]
    pub fn is_keepalive(&self) -> bool {
        matches!(self, ReplicationCopyData::KeepAlive { .. })
    }

    /// Returns true if this is a KeepAlive that requests a reply
    #[inline]
    pub fn requires_reply(&self) -> bool {
        matches!(
            self,
            ReplicationCopyData::KeepAlive {
                reply_requested: true,
                ..
            }
        )
    }
}

/// Parse a CopyData payload into a replication message.
///
/// The payload should be the CopyData content (after stripping the 'd' tag and length).
/// Returns either `XLogData` or `KeepAlive` depending on the first byte.
pub fn parse_copy_data(payload: Bytes) -> Result<ReplicationCopyData> {
    if payload.is_empty() {
        return Err(PgWireError::Protocol("empty CopyData payload".into()));
    }

    let mut b = payload;
    let kind = b.get_u8();

    match kind {
        b'w' => {
            // XLogData: wal_start(8) + wal_end(8) + server_time(8) + data(variable)
            if b.remaining() < 24 {
                return Err(PgWireError::Protocol(format!(
                    "XLogData payload too short: {} bytes (need at least 24)",
                    b.remaining()
                )));
            }
            let wal_start = Lsn(b.get_i64() as u64);
            let wal_end = Lsn(b.get_i64() as u64);
            let server_time_micros = b.get_i64();
            let data = b.copy_to_bytes(b.remaining());

            Ok(ReplicationCopyData::XLogData {
                wal_start,
                wal_end,
                server_time_micros,
                data,
            })
        }
        b'k' => {
            // KeepAlive: wal_end(8) + server_time(8) + reply_requested(1)
            if b.remaining() < 17 {
                return Err(PgWireError::Protocol(format!(
                    "KeepAlive payload too short: {} bytes (need 17)",
                    b.remaining()
                )));
            }
            let wal_end = Lsn(b.get_i64() as u64);
            let server_time_micros = b.get_i64();
            let reply_requested = b.get_u8() != 0;

            Ok(ReplicationCopyData::KeepAlive {
                wal_end,
                server_time_micros,
                reply_requested,
            })
        }
        _ => Err(PgWireError::Protocol(format!(
            "unknown CopyData kind: 0x{kind:02x} ('{}')",
            kind as char
        ))),
    }
}

/// Encode a StandbyStatusUpdate message.
///
/// This message reports the client's replay position to the server.
/// All three LSN fields (write, flush, apply) are set to the same value.
///
/// # Arguments
/// * `applied` - The LSN up to which the client has processed data
/// * `client_time_micros` - Client timestamp in microseconds since 2000-01-01
/// * `reply_requested` - If true, server should send a reply (usually false)
///
/// # Returns
/// Raw bytes suitable for sending via CopyData
pub fn encode_standby_status_update(
    applied: Lsn,
    client_time_micros: i64,
    reply_requested: bool,
) -> Vec<u8> {
    // Format: 'r' + write(8) + flush(8) + apply(8) + client_time(8) + reply(1) = 34 bytes
    let mut out = Vec::with_capacity(34);
    out.push(b'r');

    // Write position - last WAL position written to disk
    out.extend_from_slice(&(applied.0 as i64).to_be_bytes());
    // Flush position - last WAL position flushed to disk
    out.extend_from_slice(&(applied.0 as i64).to_be_bytes());
    // Apply position - last WAL position applied to standby
    out.extend_from_slice(&(applied.0 as i64).to_be_bytes());
    // Client system clock
    out.extend_from_slice(&client_time_micros.to_be_bytes());
    // Reply requested
    out.push(if reply_requested { 1 } else { 0 });

    out
}

/// PostgreSQL epoch (2000-01-01) in microseconds since Unix epoch.
pub const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Convert Unix timestamp (micros) to PostgreSQL timestamp (micros since 2000-01-01).
#[inline]
pub fn unix_to_pg_timestamp(unix_micros: i64) -> i64 {
    unix_micros - PG_EPOCH_MICROS
}

/// Convert PostgreSQL timestamp to Unix timestamp (micros).
#[inline]
pub fn pg_to_unix_timestamp(pg_micros: i64) -> i64 {
    pg_micros + PG_EPOCH_MICROS
}
