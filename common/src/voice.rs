//! Simple Voice Chat через Polarcord. Мод получает порт в пакете `voicechat:secret`:
//! клиент подменяет его на свой локальный, а звук идёт датаграммами QUIC на сервер
//! Polarcord и оттуда на голосовой порт Minecraft-сервера. Настраивать ничего не нужно.
use crate::{link::Link, mc};
use anyhow::{anyhow, Result};
use rand::Rng;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::task::JoinSet;

/// Имя канала со своей длиной впереди — так начинается тело custom payload.
const CHANNEL: &[u8] = b"\x10voicechat:secret";
/// Позиция порта и строки voiceHost в данных пакета (протокол мода 2.7).
const PORT_AT: usize = 32;
const HOST_AT: usize = 70;

pub struct Secret<'a> {
    port_at: usize,
    packet_id: i32,
    data: &'a [u8],
    pub port: u16,
    pub voice_host: String,
    tail: &'a [u8],
}

/// Пакет голосового чата, даже если формат незнаком.
pub fn is_secret(packet: &[u8]) -> bool {
    mc::split(packet).is_ok_and(|(_, body)| body.starts_with(CHANNEL))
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
    /// Куда пошёл бы сам мод. `minecraft` — адрес Minecraft-сервера («хост:порт»),
    /// `voice_host` мода важнее: он бывает пустым, портом, «хостом» или «хост:порт».
    pub fn target(&self, minecraft: &str) -> (String, u16) {
        let near = minecraft.rsplit_once(':').map_or(minecraft, |(h, _)| h);
        let (mut host, mut port) = (near.to_string(), self.port);
        let value = self.voice_host.as_str();
        if let Ok(p) = value.parse() {
            port = p;
        } else if let Some((h, p)) = value.rsplit_once(':').and_then(|(h, p)| Some((h, p.parse().ok()?))) {
            (host, port) = (h.into(), p);
        } else if !value.is_empty() {
            host = value.into();
        }
        (host.trim_matches(['[', ']']).into(), port)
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

/// Клиент: локальный порт 50000–65535 ↔ туннель. Живёт, пока жив `JoinSet`.
pub async fn client(link: Arc<Link>, note: impl Fn(&str) + Send + 'static) -> Result<(u16, JoinSet<()>)> {
    let mut socket = None;
    for _ in 0..100 {
        let port: u16 = rand::thread_rng().gen_range(50000..=65535);
        if let Ok(s) = UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).await {
            socket = Some(s);
            break;
        }
    }
    let socket = socket.ok_or_else(|| anyhow!("нет свободного порта 50000+"))?;
    let local = socket.local_addr()?.port();
    let mut incoming = link.datagrams();
    let mut task = JoinSet::new();
    task.spawn(async move {
        let mut game: Option<SocketAddr> = None;
        let mut answered = false;
        let mut buf = vec![0; 65536];
        loop {
            // Ошибки UDP (например, порт временно закрыт) не должны останавливать голос.
            tokio::select! {
                r = socket.recv_from(&mut buf) => if let Ok((n, from)) = r {
                    if game.is_none() {
                        note("мод подключился к локальному порту");
                    }
                    game = Some(from);
                    link.send_datagram(&buf[..n]);
                },
                d = incoming.recv() => {
                    let Some(d) = d else { break };
                    if !std::mem::replace(&mut answered, true) {
                        note("пришёл ответ через Polarcord");
                    }
                    if let Some(to) = game {
                        let _ = socket.send_to(&d, to).await;
                    }
                }
            }
        }
    });
    Ok((local, task))
}

/// Сервер: туннель ↔ голосовой порт Minecraft-сервера. Цель берётся только из пакета
/// самого Minecraft-сервера, клиент выбрать её не может.
pub async fn server(link: Arc<Link>, host: &str, port: u16, note: impl Fn(&str) + Send + 'static) -> Result<JoinSet<()>> {
    // Сначала IPv4, как у самого мода: для «localhost» первым часто идёт ::1, где голос не слушают.
    let target = tokio::net::lookup_host((host, port)).await?.min_by_key(SocketAddr::is_ipv6).ok_or_else(|| anyhow!("адрес не найден"))?;
    let socket = UdpSocket::bind(if target.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }).await?;
    socket.connect(target).await?;
    let mut incoming = link.datagrams();
    let mut task = JoinSet::new();
    task.spawn(async move {
        let mut buf = vec![0; 65536];
        let (mut asked, mut answered) = (false, false);
        loop {
            tokio::select! {
                r = socket.recv(&mut buf) => if let Ok(n) = r {
                    if !std::mem::replace(&mut answered, true) {
                        note("голосовой сервер отвечает");
                    }
                    link.send_datagram(&buf[..n]);
                },
                d = incoming.recv() => {
                    let Some(d) = d else { break };
                    if !std::mem::replace(&mut asked, true) {
                        note("получен звук от клиента, отправляю на голосовой сервер");
                    }
                    let _ = socket.send(&d).await;
                }
            }
        }
    });
    Ok(task)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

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
        assert_eq!(s.target("127.0.0.1:25565"), ("127.0.0.1".into(), 24454));
        assert_eq!(parse(&packet(1, "30000")).unwrap().target("mc:25565"), ("mc".into(), 30000));
        assert_eq!(parse(&packet(1, "v.example.com:5")).unwrap().target("mc:25565"), ("v.example.com".into(), 5));
        let changed = s.redirect(51234);
        let c = parse(&changed).unwrap();
        assert_eq!((c.port, c.voice_host.as_str()), (51234, "127.0.0.1:51234"));
        assert!(parse(&mc::packet(1, b"\x05other")).is_none());
    }

    /// Игра → клиент → QUIC → сервер → голосовой порт и обратно.
    #[tokio::test]
    async fn tunnel_both_ways() {
        let endpoint = net::server("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap().to_string();
        let voice = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let voice_port = voice.local_addr().unwrap().port();
        let (client_link, server_link) = (Link::new(), Link::new());
        let sl = server_link.clone();
        tokio::spawn(async move {
            let conn = endpoint.accept().await.unwrap().await.unwrap();
            let (send, recv) = conn.accept_bi().await.unwrap();
            let (w, r) = sl.streams(send, recv);
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            sl.drive(&conn, w, r, 0, tx, Arc::new(AtomicBool::new(true))).await;
        });
        let cl = client_link.clone();
        tokio::spawn(async move {
            let (_endpoint, conn) = net::connect(&addr, Duration::from_secs(5)).await.unwrap();
            let (send, recv) = conn.open_bi().await.unwrap();
            let (w, r) = cl.streams(send, recv);
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            cl.drive(&conn, w, r, 0, tx, Arc::new(AtomicBool::new(true))).await;
        });
        let _server = server(server_link.clone(), "localhost", voice_port, |_| {}).await.unwrap();
        let (port, _client) = client(client_link.clone(), |_| {}).await.unwrap();
        assert!(port >= 50000);
        let game = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut buf = [0; 2048];
        // Как и настоящий мод, повторяем, пока соединение устанавливается.
        let from = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                game.send_to(&[5; 1100], ("127.0.0.1", port)).await.unwrap();
                if let Ok(Ok((n, from))) = tokio::time::timeout(Duration::from_millis(200), voice.recv_from(&mut buf)).await {
                    assert_eq!(n, 1100);
                    break from;
                }
            }
        }).await.unwrap();
        voice.send_to(b"yo", from).await.unwrap();
        let n = tokio::time::timeout(Duration::from_secs(5), game.recv(&mut buf)).await.unwrap().unwrap();
        assert_eq!(&buf[..n], b"yo");
    }
}
