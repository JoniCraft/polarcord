//! Минимум протокола Minecraft: VarInt, строки, кадры пакетов и сжатие.
use anyhow::{anyhow, bail, Result};
use flate2::{read::ZlibDecoder, write::ZlibEncoder, Compression};
use std::io::{Read, Write};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

const MAX: usize = 8 << 20;

pub fn put_varint(out: &mut Vec<u8>, v: i32) {
    let mut v = v as u32;
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub fn put_str(out: &mut Vec<u8>, s: &str) {
    put_varint(out, s.len() as i32);
    out.extend_from_slice(s.as_bytes());
}

pub fn take<'a>(b: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if b.len() < n {
        bail!("обрезанный пакет");
    }
    let (a, rest) = b.split_at(n);
    *b = rest;
    Ok(a)
}

pub fn varint(b: &mut &[u8]) -> Result<i32> {
    let mut v = 0u32;
    for i in 0..5 {
        let x = take(b, 1)?[0];
        v |= ((x & 0x7f) as u32) << (7 * i);
        if x & 0x80 == 0 {
            return Ok(v as i32);
        }
    }
    bail!("слишком длинный VarInt")
}

pub fn string(b: &mut &[u8]) -> Result<String> {
    let n = varint(b)? as usize;
    Ok(String::from_utf8_lossy(take(b, n)?).into_owned())
}

/// ID пакета и его тело.
pub fn split(p: &[u8]) -> Result<(i32, &[u8])> {
    let mut b = p;
    let id = varint(&mut b)?;
    Ok((id, b))
}

pub fn packet(id: i32, body: &[u8]) -> Vec<u8> {
    let mut p = Vec::with_capacity(body.len() + 2);
    put_varint(&mut p, id);
    p.extend_from_slice(body);
    p
}

pub async fn read_packet<R: AsyncRead + Unpin>(r: &mut R, compressed: bool) -> Result<Vec<u8>> {
    let mut len = 0usize;
    for i in 0..4 {
        let x = r.read_u8().await?;
        len |= ((x & 0x7f) as usize) << (7 * i);
        if x & 0x80 == 0 {
            break;
        }
    }
    if len == 0 || len > MAX {
        bail!("неверная длина пакета");
    }
    let mut data = vec![0; len];
    r.read_exact(&mut data).await?;
    if !compressed {
        return Ok(data);
    }
    let mut b = &data[..];
    let full = varint(&mut b)? as usize;
    if full == 0 {
        return Ok(b.to_vec());
    }
    if full > MAX {
        bail!("слишком большой пакет");
    }
    let mut out = Vec::with_capacity(full);
    ZlibDecoder::new(b).take(MAX as u64).read_to_end(&mut out)?;
    Ok(out)
}

/// `threshold = None` — сжатие выключено.
pub async fn write_packet<W: AsyncWrite + Unpin>(w: &mut W, p: &[u8], threshold: Option<i32>) -> Result<()> {
    let mut body = Vec::new();
    match threshold {
        None => body.extend_from_slice(p),
        Some(t) if (p.len() as i32) < t => {
            body.push(0);
            body.extend_from_slice(p);
        }
        Some(_) => {
            put_varint(&mut body, p.len() as i32);
            let mut z = ZlibEncoder::new(body, Compression::default());
            z.write_all(p)?;
            body = z.finish()?;
        }
    }
    let mut frame = Vec::with_capacity(body.len() + 3);
    put_varint(&mut frame, body.len() as i32);
    frame.extend_from_slice(&body);
    tokio::time::timeout(std::time::Duration::from_secs(30), w.write_all(&frame))
        .await
        .map_err(|_| anyhow!("таймаут записи"))??;
    Ok(())
}

/// Читает пакеты отдельной задачей (чтение кадра нельзя прерывать в select!).
pub async fn pump<R: AsyncRead + Unpin>(mut r: R, compressed: bool, tx: mpsc::Sender<Vec<u8>>) {
    while let Ok(p) = read_packet(&mut r, compressed).await {
        if tx.send(p).await.is_err() {
            break;
        }
    }
}

/// Текстовый компонент в сетевом NBT (строковый тег).
pub fn nbt_text(s: &str) -> Vec<u8> {
    let mut v = vec![8];
    v.extend_from_slice(&(s.len() as u16).to_be_bytes());
    v.extend_from_slice(s.as_bytes());
    v
}
