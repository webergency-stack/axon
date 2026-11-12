use crate::bytes::{Bytes, BytesMut};
use crate::error::AxonCodecError;
use crate::json::{self, CodecError, FromJson, ToJson, Value};

/// Fixed 4-byte record count header (`[count: u32 BE]`) for binary `FetchResp` batches.
pub const FETCH_BATCH_HEADER_LEN: usize = 4;

/// Fixed per-record header overhead in binary `FetchResp` batches:
/// `offset (8 B) + timestamp_ms (8 B) + key_len (2 B) + payload_len (4 B) = 22 B`.
pub const FETCH_RECORD_FIXED_LEN: usize = 8 + 8 + 2 + 4;

/// Default `max_count` when omitted in JSON `FetchOffset` requests.
pub const DEFAULT_FETCH_MAX_COUNT: u32 = 100;

/// Decoded stream record from a `FetchResp` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRecord {
    pub offset: u64,
    pub timestamp_ms: u64,
    pub key: Option<String>,
    pub payload: Bytes,
}

impl ToJson for FetchRecord {
    fn to_json(&self) -> Value {
        json::json!({
            "offset": self.offset,
            "payload": self.payload,
            "key": self.key,
            "timestamp_ms": self.timestamp_ms,
        })
    }
}

impl FromJson for FetchRecord {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            offset: val.get_as("offset")?,
            payload: val.get_as("payload")?,
            key: val.get_as_opt("key")?,
            timestamp_ms: val.get_or_default("timestamp_ms"),
        })
    }
}

/// Parsed `FetchOffset` request parameters (binary or JSON).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchOffsetRequest {
    pub queue: String,
    pub group_id: String,
    pub offset: u64,
    pub max_count: u32,
    pub partition: u32,
}

/// Encodes a compact binary `FetchOffset` request payload:
/// `[queue_len: u16 BE][queue][group_len: u16 BE][group_id][offset: u64 BE][max_count: u32 BE][partition: u32 BE]`.
pub fn encode_fetch_offset_request(
    queue: &str,
    group_id: &str,
    offset: u64,
    max_count: u32,
    partition: u32,
) -> Bytes {
    let qb = queue.as_bytes();
    let gb = group_id.as_bytes();
    let mut buf = BytesMut::with_capacity(2 + qb.len() + 2 + gb.len() + 8 + 4 + 4);
    buf.put_u16(qb.len() as u16);
    buf.put_slice(qb);
    buf.put_u16(gb.len() as u16);
    buf.put_slice(gb);
    buf.put_u64(offset);
    buf.put_u32(max_count);
    buf.put_u32(partition);
    buf.freeze()
}

/// Decodes a `FetchOffset` request payload from either compact binary framing or legacy JSON.
pub fn decode_fetch_offset_request(payload: &[u8]) -> Result<FetchOffsetRequest, AxonCodecError> {
    if payload.starts_with(b"{") {
        let val =
            json::from_slice::<Value>(payload).map_err(AxonCodecError::InvalidBatchPayload)?;
        let queue = val["queue"]
            .as_str()
            .ok_or_else(|| AxonCodecError::InvalidBatchPayload("missing queue".to_string()))?
            .to_string();
        let group_id = val["group_id"]
            .as_str()
            .ok_or_else(|| AxonCodecError::InvalidBatchPayload("missing group_id".to_string()))?
            .to_string();
        let offset = val["offset"]
            .as_u64()
            .ok_or_else(|| AxonCodecError::InvalidBatchPayload("missing offset".to_string()))?;
        let max_count = val["max_count"]
            .as_u64()
            .map(|n| n.min(u32::MAX as u64) as u32)
            .unwrap_or(DEFAULT_FETCH_MAX_COUNT);
        let partition = val["partition"]
            .as_u64()
            .map(|n| n.min(u32::MAX as u64) as u32)
            .unwrap_or(0);
        return Ok(FetchOffsetRequest {
            queue,
            group_id,
            offset,
            max_count,
            partition,
        });
    }

    if payload.len() < 16 {
        return Err(AxonCodecError::InvalidBatchPayload(
            "FetchOffset binary payload shorter than 16 bytes".to_string(),
        ));
    }

    let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut idx = 2 + q_len;
    if payload.len() < idx + 2 {
        return Err(AxonCodecError::InvalidBatchPayload(
            "FetchOffset queue length exceeds payload".to_string(),
        ));
    }
    let queue = std::str::from_utf8(&payload[2..idx])
        .map_err(|_| AxonCodecError::InvalidBatchPayload("invalid UTF-8 queue".to_string()))?
        .to_string();

    let g_len = u16::from_be_bytes([payload[idx], payload[idx + 1]]) as usize;
    idx += 2;
    if payload.len() < idx + g_len + 8 + 4 {
        return Err(AxonCodecError::InvalidBatchPayload(
            "FetchOffset group_id/fields truncated".to_string(),
        ));
    }
    let group_id = std::str::from_utf8(&payload[idx..idx + g_len])
        .map_err(|_| AxonCodecError::InvalidBatchPayload("invalid UTF-8 group_id".to_string()))?
        .to_string();
    idx += g_len;

    let offset = u64::from_be_bytes(payload[idx..idx + 8].try_into().unwrap());
    idx += 8;
    let max_count = u32::from_be_bytes(payload[idx..idx + 4].try_into().unwrap());
    idx += 4;
    let partition = if payload.len() >= idx + 4 {
        u32::from_be_bytes(payload[idx..idx + 4].try_into().unwrap())
    } else {
        0
    };

    Ok(FetchOffsetRequest {
        queue,
        group_id,
        offset,
        max_count,
        partition,
    })
}

/// Encodes stream records into the compact binary `FetchResp` batch wire layout:
///
/// ```text
/// [count: u32 BE]
/// count * (
///     [offset: u64 BE]
///     [timestamp_ms: u64 BE]
///     [key_len: u16 BE]
///     [key: UTF-8 bytes (key_len B)]
///     [payload_len: u32 BE]
///     [payload: raw bytes (payload_len B)]
/// )
/// ```
pub fn encode_fetch_records<'a, I>(records: I) -> Bytes
where
    I: IntoIterator<Item = (u64, u64, Option<&'a str>, &'a [u8])>,
    I::IntoIter: ExactSizeIterator + Clone,
{
    let iter = records.into_iter();
    let count = iter.len();
    let mut total_len = FETCH_BATCH_HEADER_LEN;
    for (_, _, key, payload) in iter.clone() {
        let key_len = match key {
            Some(k) if !k.is_empty() => k.len().min(u16::MAX as usize),
            _ => 0,
        };
        total_len += FETCH_RECORD_FIXED_LEN + key_len + payload.len();
    }

    let mut buf = BytesMut::with_capacity(total_len);
    buf.put_u32(count as u32);
    for (offset, timestamp_ms, key, payload) in iter {
        buf.put_u64(offset);
        buf.put_u64(timestamp_ms);
        match key {
            Some(k) if !k.is_empty() => {
                let kb = &k.as_bytes()[..k.len().min(u16::MAX as usize)];
                buf.put_u16(kb.len() as u16);
                buf.put_slice(kb);
            }
            _ => {
                buf.put_u16(0);
            }
        }
        buf.put_u32(payload.len() as u32);
        buf.put_slice(payload);
    }
    buf.freeze()
}

/// Encodes a slice of [`FetchRecord`]s into the compact binary `FetchResp` batch layout.
pub fn encode_fetch_batch(records: &[FetchRecord]) -> Bytes {
    encode_fetch_records(records.iter().map(|r| {
        (
            r.offset,
            r.timestamp_ms,
            r.key.as_deref(),
            r.payload.as_ref(),
        )
    }))
}

/// Decodes a `FetchResp` payload into [`FetchRecord`]s using zero-copy [`Bytes::slice`] views.
///
/// Automatically falls back to legacy JSON array decoding if the payload begins with `b'['`
/// (`0x5B`), which can never collide with `[count: u32 BE]` in any valid 32-bit `StandardFrame`
/// (`max count <= u32::MAX / 22 = 0x0BA2_E8B9`, so byte 0 is always `<= 0x0B`).
pub fn decode_fetch_batch(buf: &Bytes) -> Result<Vec<FetchRecord>, AxonCodecError> {
    let slice = buf.as_ref();
    if slice.is_empty() {
        return Ok(Vec::new());
    }

    if slice[0] == b'[' {
        return json::from_slice::<Vec<FetchRecord>>(slice)
            .map_err(AxonCodecError::InvalidBatchPayload);
    }

    if slice.len() < FETCH_BATCH_HEADER_LEN {
        return Err(AxonCodecError::InvalidBatchPayload(format!(
            "FetchResp binary header truncated: {} < 4 bytes",
            slice.len()
        )));
    }

    let count = u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize;
    let max_possible = (slice.len() - FETCH_BATCH_HEADER_LEN) / FETCH_RECORD_FIXED_LEN;
    if count > max_possible {
        return Err(AxonCodecError::InvalidBatchPayload(format!(
            "FetchResp record count {} exceeds remaining buffer ({} bytes)",
            count,
            slice.len() - FETCH_BATCH_HEADER_LEN
        )));
    }

    let mut records = Vec::with_capacity(count);
    let mut idx = FETCH_BATCH_HEADER_LEN;

    for _ in 0..count {
        if idx + 18 > slice.len() {
            return Err(AxonCodecError::InvalidBatchPayload(
                "FetchResp record fixed header truncated".to_string(),
            ));
        }

        let offset = u64::from_be_bytes(slice[idx..idx + 8].try_into().unwrap());
        idx += 8;
        let timestamp_ms = u64::from_be_bytes(slice[idx..idx + 8].try_into().unwrap());
        idx += 8;
        let key_len = u16::from_be_bytes([slice[idx], slice[idx + 1]]) as usize;
        idx += 2;

        let key_end = idx.checked_add(key_len).ok_or_else(|| {
            AxonCodecError::InvalidBatchPayload("FetchResp key length overflow".to_string())
        })?;
        let len_end = key_end.checked_add(4).ok_or_else(|| {
            AxonCodecError::InvalidBatchPayload("FetchResp payload_len offset overflow".to_string())
        })?;
        if len_end > slice.len() {
            return Err(AxonCodecError::InvalidBatchPayload(
                "FetchResp key or payload_len truncated".to_string(),
            ));
        }

        let key = if key_len > 0 {
            let s = std::str::from_utf8(&slice[idx..key_end]).map_err(|_| {
                AxonCodecError::InvalidBatchPayload("FetchResp invalid UTF-8 key".to_string())
            })?;
            Some(s.to_string())
        } else {
            None
        };
        idx = key_end;

        let payload_len = u32::from_be_bytes(slice[idx..idx + 4].try_into().unwrap()) as usize;
        idx += 4;

        let payload_end = idx.checked_add(payload_len).ok_or_else(|| {
            AxonCodecError::InvalidBatchPayload("FetchResp payload length overflow".to_string())
        })?;
        if payload_end > slice.len() {
            return Err(AxonCodecError::InvalidBatchPayload(
                "FetchResp record payload truncated".to_string(),
            ));
        }

        let payload = buf.slice(idx..payload_end);
        idx = payload_end;

        records.push(FetchRecord {
            offset,
            timestamp_ms,
            key,
            payload,
        });
    }

    if idx != slice.len() {
        return Err(AxonCodecError::InvalidBatchPayload(format!(
            "FetchResp trailing bytes: consumed {} of {}",
            idx,
            slice.len()
        )));
    }

    Ok(records)
}

/// Decodes a `FetchResp` byte slice into [`FetchRecord`]s (binary batch or legacy JSON array).
pub fn decode_fetch_batch_slice(slice: &[u8]) -> Result<Vec<FetchRecord>, AxonCodecError> {
    if slice.is_empty() {
        return Ok(Vec::new());
    }
    if slice[0] == b'[' {
        return json::from_slice::<Vec<FetchRecord>>(slice)
            .map_err(AxonCodecError::InvalidBatchPayload);
    }
    decode_fetch_batch(&Bytes::copy_from_slice(slice))
}

/// Encodes a compact binary `Publish` batch payload (`FrameFlags::batch = true`):
/// `[queue_len: u16 BE][queue][topic_len: u16 BE][topic][count: u32 BE] + count * [len: u32 BE][payload]`.
pub fn encode_publish_batch<I, P>(queue: &str, topic: &str, payloads: I) -> Bytes
where
    I: IntoIterator<Item = P>,
    I::IntoIter: ExactSizeIterator + Clone,
    P: AsRef<[u8]>,
{
    let qb = queue.as_bytes();
    let tb = topic.as_bytes();
    let iter = payloads.into_iter();
    let count = iter.len();

    let mut total_len = 2 + qb.len() + 2 + tb.len() + 4;
    for item in iter.clone() {
        total_len += 4 + item.as_ref().len();
    }

    let mut buf = BytesMut::with_capacity(total_len);
    buf.put_u16(qb.len() as u16);
    buf.put_slice(qb);
    buf.put_u16(tb.len() as u16);
    buf.put_slice(tb);
    buf.put_u32(count as u32);
    for item in iter {
        let slice = item.as_ref();
        buf.put_u32(slice.len() as u32);
        buf.put_slice(slice);
    }
    buf.freeze()
}

/// Decodes a binary `Publish` batch payload using zero-copy [`Bytes::slice`] views.
pub fn decode_publish_batch(buf: &Bytes) -> Result<(String, String, Vec<Bytes>), AxonCodecError> {
    let slice = buf.as_ref();
    if slice.len() < 8 {
        return Err(AxonCodecError::InvalidBatchPayload(
            "PublishBatch payload shorter than 8 bytes".to_string(),
        ));
    }

    let q_len = u16::from_be_bytes([slice[0], slice[1]]) as usize;
    let mut idx = 2 + q_len;
    if slice.len() < idx + 6 {
        return Err(AxonCodecError::InvalidBatchPayload(
            "PublishBatch queue/topic header truncated".to_string(),
        ));
    }
    let queue = std::str::from_utf8(&slice[2..idx])
        .map_err(|_| AxonCodecError::InvalidBatchPayload("invalid UTF-8 queue".to_string()))?
        .to_string();

    let t_len = u16::from_be_bytes([slice[idx], slice[idx + 1]]) as usize;
    idx += 2;
    if slice.len() < idx + t_len + 4 {
        return Err(AxonCodecError::InvalidBatchPayload(
            "PublishBatch topic/count truncated".to_string(),
        ));
    }
    let topic = std::str::from_utf8(&slice[idx..idx + t_len])
        .map_err(|_| AxonCodecError::InvalidBatchPayload("invalid UTF-8 topic".to_string()))?
        .to_string();
    idx += t_len;

    let count = u32::from_be_bytes(slice[idx..idx + 4].try_into().unwrap()) as usize;
    idx += 4;

    let max_possible = (slice.len() - idx) / 4;
    if count > max_possible {
        return Err(AxonCodecError::InvalidBatchPayload(format!(
            "PublishBatch count {} exceeds remaining payload",
            count
        )));
    }

    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        if idx + 4 > slice.len() {
            return Err(AxonCodecError::InvalidBatchPayload(
                "PublishBatch item length truncated".to_string(),
            ));
        }
        let item_len = u32::from_be_bytes(slice[idx..idx + 4].try_into().unwrap()) as usize;
        idx += 4;
        let end = idx.checked_add(item_len).ok_or_else(|| {
            AxonCodecError::InvalidBatchPayload("PublishBatch item length overflow".to_string())
        })?;
        if end > slice.len() {
            return Err(AxonCodecError::InvalidBatchPayload(
                "PublishBatch item payload truncated".to_string(),
            ));
        }
        items.push(buf.slice(idx..end));
        idx = end;
    }

    if idx != slice.len() {
        return Err(AxonCodecError::InvalidBatchPayload(
            "PublishBatch trailing bytes".to_string(),
        ));
    }

    Ok((queue, topic, items))
}
