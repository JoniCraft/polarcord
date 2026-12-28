//! Общая часть: формат сообщений между клиентом и сервером, возобновляемая
//! очередь поверх QUIC (UDP) и минимальный кодек протокола Minecraft.
pub mod link;
pub mod mc;
pub mod net;
pub mod voice;

/// Сколько кусочков чанков сервер считает сохранёнными у клиента (около 250 МБ на диске).
/// Сверх этого новые куски передаются целиком и клиент может их не хранить.
pub const MAX_PIECES: usize = 200_000;

use serde::{Deserialize, Serialize};

/// ID пакетов Minecraft. Значения по умолчанию — Java Edition 26.4 (протокол 778).
/// Хранятся в server.toml и передаются клиенту: при обновлении игры правится только он.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Ids {
    // сервер -> игра, конфигурация
    pub cfg_disconnect: i32,
    pub cfg_finish: i32,
    pub cfg_keepalive: i32,
    pub cfg_ping: i32,
    // сервер -> игра, игра
    pub batch_finished: i32,
    pub batch_start: i32,
    pub disconnect: i32,
    pub forget_chunk: i32,
    pub keepalive: i32,
    pub chunk: i32,
    pub particles: i32,
    pub login: i32,
    pub ping: i32,
    pub respawn: i32,
    pub action_bar: i32,
    pub view_distance: i32,
    pub start_config: i32,
    pub block_entity: i32,
    pub block_event: i32,
    pub block_update: i32,
    pub chunk_biomes: i32,
    pub chunk_center: i32,
    pub light_update: i32,
    pub section_update: i32,
    // игра -> сервер, конфигурация
    pub s_cfg_info: i32,
    pub s_cfg_finish: i32,
    pub s_cfg_keepalive: i32,
    pub s_cfg_pong: i32,
    // игра -> сервер, игра
    pub s_batch_received: i32,
    pub s_info: i32,
    pub s_config_ack: i32,
    pub s_keepalive: i32,
    pub s_move_first: i32,
    pub s_move_last: i32,
    pub s_pong: i32,
}

impl Default for Ids {
    fn default() -> Self {
        Ids {
            cfg_disconnect: 0x02, cfg_finish: 0x03, cfg_keepalive: 0x04, cfg_ping: 0x05,
            batch_finished: 0x0c, batch_start: 0x0d, disconnect: 0x21, forget_chunk: 0x27,
            keepalive: 0x2e, chunk: 0x2f, particles: 0x31, login: 0x33, ping: 0x3f,
            respawn: 0x55, action_bar: 0x5a, view_distance: 0x62, start_config: 0x79,
            block_entity: 0x07, block_event: 0x08, block_update: 0x09, chunk_biomes: 0x0e, chunk_center: 0x61,
            light_update: 0x32, section_update: 0x57,
            s_cfg_info: 0x00, s_cfg_finish: 0x03, s_cfg_keepalive: 0x04, s_cfg_pong: 0x05,
            s_batch_received: 0x0b, s_info: 0x0e, s_config_ack: 0x10, s_keepalive: 0x1c,
            s_move_first: 0x1e, s_move_last: 0x21, s_pong: 0x2d,
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub enum Msg {
    // Служебные (без номера, не повторяются после переподключения)
    Hello { auth: [u8; 32], name: String, uuid: [u8; 16], protocol: i32, session: Option<u64>, got: u64, licensed: bool },
    Welcome { proof: [u8; 32], session: u64, resumed: bool, got: u64, ids: Ids, timeout: u64 },
    Refused(String),
    Ping(u64),
    Pong { time: u64, queued: u64, mc: bool },
    Ack(u64),
    // Нумерованные: доставляются строго по порядку и без потерь
    Manifest(Vec<u64>),
    LoginOk(Vec<u8>),
    Packet(Vec<u8>),
    Chunk(Vec<Part>),
    Closed(String),
    /// Сервер просит подтвердить лицензию у Mojang, клиент отвечает, получилось ли.
    Verify(String),
    Verified(bool),
}

/// Кусок пакета чанка: новый или уже лежащий в кэше клиента.
#[derive(Serialize, Deserialize, Debug)]
pub enum Part {
    Ref(u64),
    New(Vec<u8>),
}

const GEAR: [u64; 256] = {
    let mut t = [0u64; 256];
    let mut i = 0;
    while i < 256 {
        let mut x = (i as u64 + 1).wrapping_mul(0x9E3779B97F4A7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        t[i] = x ^ (x >> 31);
        i += 1;
    }
    t
};

/// Режет данные по содержимому (256–4096 байт, в среднем около 1 КБ): изменение
/// или перестановка в одном месте не портит остальные куски.
pub fn pieces(mut data: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    while !data.is_empty() {
        let mut h = 0u64;
        let mut end = data.len().min(4096);
        for (i, b) in data[..end].iter().enumerate() {
            h = (h << 1).wrapping_add(GEAR[*b as usize]);
            if i >= 256 && h >> 54 == 0 {
                end = i + 1;
                break;
            }
        }
        let (a, rest) = data.split_at(end);
        out.push(a);
        data = rest;
    }
    out
}

pub fn chunk_hash(body: &[u8]) -> u64 {
    u64::from_le_bytes(blake3::hash(body).as_bytes()[..8].try_into().unwrap())
}

pub fn now() -> String {
    chrono::Local::now().format("%H:%M:%S").to_string()
}

pub fn log_to_file(path: &str, line: &str) {
    use std::io::Write;
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(f, "{} {line}", chrono::Local::now().format("%Y-%m-%d"));
    }
}
