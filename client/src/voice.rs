//! Simple Voice Chat: мод получает порт в пакете `voicechat:secret` и шлёт звук по UDP.
//! Клиент подменяет адрес на свой локальный порт и пересылает UDP на сервер голосового чата.
//! Звук идёт напрямую, минуя сервер Polarcord.
use anyhow::{anyhow, Result};
use polarcord_common::mc;
use rand::Rng;
use std::net::{Ipv4Addr, SocketAddr};
use tokio::net::UdpSocket;
use tokio::task::JoinSet;

/// Имя канала со своей длиной впереди — так начинается тело custom payload.
const CHANNEL: &[u8] = b"\x10voicechat:secret";
/// Позиция порта и строки voiceHost в данных пакета (протокол мода 2.7).
const PORT_AT: usize = 32;
const HOST_AT: usize = 70;

/// Куда мод послал бы звук и остальное содержимое пакета.
pub struct Secret<'a> {
    port_at: usize,
    packet_id: i32,
    data: &'a [u8],
    pub port: u16,
    pub voice_host: String,
    tail: &'a [u8],
}

/// `None` — это другой пакет или незнакомый формат: его передаём без изменений.
pub fn parse(packet: &[u8]) -> Option<Secret<'_>> {
    let (packet_id, body) = mc::split(packet).ok()?;
    let data = body.strip_prefix(CHANNEL)?;
    // В старом формате отсутствует UUID соединения.
    parse_fields(packet_id, data, PORT_AT).or_else(|| parse_fields(packet_id, data, 16))
}

fn parse_fields(packet_id: i32, data: &[u8], port_at: usize) -> Option<Secret<'_>> {
    let port = i32::from_be_bytes(data.get(port_at..port_at + 4)?.try_into().ok()?);
    let mut tail = data.get(port_at + (HOST_AT - PORT_AT)..)?;
    let voice_host = mc::string(&mut tail).ok()?;
    if tail.len() != 1 {
        return None;
    }
    Some(Secret { port_at, packet_id, data, port: u16::try_from(port).ok()?, voice_host, tail })
}

impl Secret<'_> {
    /// Адрес сервера голосового чата. `manual` — из настроек, он важнее присланного.
    pub fn target(&self, manual: &str) -> Option<(String, u16)> {
        let (mut host, mut port) = (String::new(), self.port);
        // voiceHost бывает пустым, номером порта, «хостом» или «хост:порт».
        for value in [self.voice_host.as_str(), manual.trim()] {
            if let Ok(p) = value.parse() {
                port = p;
            } else if let Some((h, p)) = value.rsplit_once(':').and_then(|(h, p)| Some((h, p.parse().ok()?))) {
                (host, port) = (h.into(), p);
            } else if !value.is_empty() {
                host = value.into();
            }
        }
        (!host.is_empty()).then_some((host, port))
    }

    /// Тот же пакет, но мод пойдёт на 127.0.0.1:`local`.
    pub fn redirect(&self, local: u16) -> Vec<u8> {
        let mut data = self.data[..self.port_at + (HOST_AT - PORT_AT)].to_vec();
        data[self.port_at..self.port_at + 4].copy_from_slice(&(local as i32).to_be_bytes());
        mc::put_str(&mut data, &format!("127.0.0.1:{local}"));
        data.extend_from_slice(self.tail);
        mc::packet(self.packet_id, &[CHANNEL, &data].concat())
    }
}

/// Случайный свободный порт из диапазона 50000–65535.
async fn bind_local() -> Result<UdpSocket> {
    for _ in 0..100 {
        let port: u16 = rand::thread_rng().gen_range(50000..=65535);
        if let Ok(s) = UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).await {
            return Ok(s);
        }
    }
    Err(anyhow!("нет свободного порта 50000+"))
}

/// Запускает пересылку; она живёт, пока жив возвращённый `JoinSet`.
pub async fn relay(host: &str, port: u16) -> Result<(u16, JoinSet<()>)> {
    let target = tokio::net::lookup_host((host, port)).await?.next().ok_or_else(|| anyhow!("адрес не найден"))?;
    let outside = UdpSocket::bind(if target.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }).await?;
    outside.connect(target).await?;
    let inside = bind_local().await?;
    let local = inside.local_addr()?.port();
    let mut task = JoinSet::new();
    task.spawn(async move {
        let mut game: Option<SocketAddr> = None;
        let (mut up, mut down) = (vec![0; 65536], vec![0; 65536]);
        loop {
            // Ошибки UDP (например, порт временно закрыт) не должны останавливать голос.
            tokio::select! {
                r = inside.recv_from(&mut up) => if let Ok((n, from)) = r {
                    game = Some(from);
                    let _ = outside.send(&up[..n]).await;
                },
                r = outside.recv(&mut down) => if let (Ok(n), Some(to)) = (r, game) {
                    let _ = inside.send_to(&down[..n], to).await;
                },
            }
        }
    });
    Ok((local, task))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(port: u16, host: &str) -> Vec<u8> {
        let mut data = vec![7; HOST_AT];
        data[PORT_AT..PORT_AT + 4].copy_from_slice(&(port as i32).to_be_bytes());
        mc::put_str(&mut data, host);
        data.push(1);
        mc::packet(0x18, &[CHANNEL, &data].concat())
    }

    #[test]
    fn legacy_redirect() {
        let mut p = packet(24454, "example.org");
        let offset = p.len() - (HOST_AT + 13) + 16;
        p.drain(offset..offset + 16);
        let secret = parse(&p).unwrap();
        assert_eq!(secret.port, 24454);
        assert_eq!(secret.voice_host, "example.org");
        let redirected = secret.redirect(51234);
        assert_eq!(parse(&redirected).unwrap().port, 51234);
    }

    #[test]
    fn target_and_redirect() {
        let p = packet(24454, "");
        let s = parse(&p).unwrap();
        assert_eq!(s.target(""), None);
        assert_eq!(s.target("mc.example.com"), Some(("mc.example.com".into(), 24454)));
        assert_eq!(s.target("mc.example.com:5000"), Some(("mc.example.com".into(), 5000)));
        let p2 = packet(24454, "voice.example.com:30000");
        assert_eq!(parse(&p2).unwrap().target(""), Some(("voice.example.com".into(), 30000)));
        let changed = s.redirect(51234);
        let c = parse(&changed).unwrap();
        assert_eq!((c.port, c.voice_host.as_str(), c.tail), (51234, "127.0.0.1:51234", &[1u8][..]));
        assert!(parse(&mc::packet(1, b"\x05other")).is_none());
    }

    #[tokio::test]
    async fn relays_both_ways() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (port, _task) = relay("127.0.0.1", server.local_addr().unwrap().port()).await.unwrap();
        assert!(port >= 50000);
        let game = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        game.send_to(b"hi", ("127.0.0.1", port)).await.unwrap();
        let mut buf = [0; 16];
        let (n, from) = server.recv_from(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"hi");
        server.send_to(b"yo", from).await.unwrap();
        let n = game.recv(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"yo");
    }
}
