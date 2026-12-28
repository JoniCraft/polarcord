//! Link переживает разрывы соединения: нумерованные сообщения лежат в очереди,
//! пока собеседник не подтвердит приём, и после переподключения досылаются.
use crate::{chunk_hash, pieces, Msg, Part, MAX_PIECES};
use anyhow::{bail, Result};
use async_compression::{tokio::bufread::ZstdDecoder, tokio::write::ZstdEncoder, Level};
use std::collections::{HashSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, ReadBuf};
use tokio::sync::{mpsc, Notify};

/// Столько секунд полной тишины — и UDP-соединение пересоздаётся.
pub const STALL: Duration = Duration::from_secs(10);

pub type Writer = ZstdEncoder<quinn::SendStream>;
pub type Reader = ZstdDecoder<BufReader<Counted>>;

/// Считает принятые (сжатые) байты и отмечает время последнего приёма.
pub struct Counted {
    inner: quinn::RecvStream,
    link: Arc<Link>,
}

impl AsyncRead for Counted {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let r = AsyncRead::poll_read(Pin::new(&mut self.inner), cx, buf);
        let n = buf.filled().len() - before;
        if n > 0 {
            self.link.rx_bytes.fetch_add(n as u64, Relaxed);
            self.link.touch();
        }
        r
    }
}

type Key = (i32, i32);

struct Pending {
    key: Key,
    body: Vec<u8>,
    /// Изменения этого чанка, пришедшие, пока он ждал.
    after: Vec<Vec<u8>>,
}

impl Pending {
    fn len(&self) -> usize {
        self.body.len() + self.after.iter().map(Vec::len).sum::<usize>()
    }
}

#[derive(Default)]
struct Outbox {
    last_seq: u64,
    /// Отправлено, но не подтверждено: досылается после переподключения.
    sent: VecDeque<(u64, Arc<Vec<u8>>)>,
    sent_bytes: usize,
    high: VecDeque<Vec<u8>>,
    /// Чанки ещё не закодированы: ближайший к игроку уходит первым, ненужные выбрасываются.
    low: Vec<Pending>,
    center: Key,
    /// Кусочки, которые уже есть у клиента.
    known: HashSet<u64>,
    bytes: usize,
    control: Vec<Vec<u8>>,
}

impl Outbox {
    /// Следующий кадр после `cursor`: досылка, затем срочное, затем чанки (пока окно не заполнено).
    fn next(&mut self, cursor: u64, window: usize, stats: &ChunkStats) -> Option<(u64, Arc<Vec<u8>>)> {
        let i = self.sent.partition_point(|f| f.0 <= cursor);
        if let Some(f) = self.sent.get(i) {
            return Some(f.clone());
        }
        let mut f = match self.high.pop_front() {
            Some(f) => f,
            None if self.sent_bytes < window => {
                let c = self.center;
                let distance = |k: Key| (k.0 as i64 - c.0 as i64).pow(2) + (k.1 as i64 - c.1 as i64).pow(2);
                let i = (0..self.low.len()).min_by_key(|&i| distance(self.low[i].key))?;
                let p = self.low.remove(i);
                self.bytes -= p.len();
                let parts = pieces(&p.body).into_iter().map(|piece| {
                    let hash = chunk_hash(piece);
                    stats.bytes.fetch_add(piece.len() as u64, Relaxed);
                    if self.known.contains(&hash) {
                        stats.cached.fetch_add(piece.len() as u64, Relaxed);
                        Part::Ref(hash)
                    } else {
                        if self.known.len() < MAX_PIECES {
                            self.known.insert(hash);
                        }
                        Part::New(piece.to_vec())
                    }
                }).collect();
                stats.count.fetch_add(1, Relaxed);
                let f = frame(0, &Msg::Chunk(parts));
                self.bytes += f.len();
                // Изменения чанка идут сразу следом за ним.
                for a in p.after.into_iter().rev() {
                    self.bytes += a.len();
                    self.high.push_front(a);
                }
                f
            }
            None => return None,
        };
        self.last_seq += 1;
        f[4..12].copy_from_slice(&self.last_seq.to_be_bytes());
        let f = Arc::new(f);
        self.sent_bytes += f.len();
        self.sent.push_back((self.last_seq, f.clone()));
        Some((self.last_seq, f))
    }
}

#[derive(Default)]
pub struct ChunkStats {
    pub count: AtomicU64,
    pub bytes: AtomicU64,
    pub cached: AtomicU64,
}

pub struct Link {
    pub chunks: ChunkStats,
    /// Наименьший замеченный пинг — для подбора окна.
    min_rtt: AtomicU64,
    out: Mutex<Outbox>,
    wake: Notify,
    start: Instant,
    last_rx: AtomicU64,
    pub got: AtomicU64,
    pub rtt_ms: AtomicU64,
    pub rx_bytes: AtomicU64,
    pub tx_bytes: AtomicU64,
    pub peer_queued: AtomicU64,
    /// Сколько байт чанков может быть в пути: чем меньше, тем быстрее проходит срочное.
    pub window: AtomicU64,
    /// Наибольший принимаемый кадр.
    pub max_frame: AtomicU64,
    pub peer_mc: AtomicBool,
    pub connected: AtomicBool,
    /// Текущее соединение и получатель его датаграмм (голосовой чат).
    conn: Mutex<Option<quinn::Connection>>,
    voice: Mutex<Option<mpsc::Sender<Vec<u8>>>>,
}

fn frame(seq: u64, msg: &Msg) -> Vec<u8> {
    let body = postcard::to_stdvec(msg).expect("serialize");
    let mut f = Vec::with_capacity(body.len() + 12);
    f.extend_from_slice(&((body.len() + 8) as u32).to_be_bytes());
    f.extend_from_slice(&seq.to_be_bytes());
    f.extend_from_slice(&body);
    f
}

/// Переносит учёт принятых байт на Link найденной сессии.
pub fn rebind(r: &mut Reader, link: &Arc<Link>) {
    r.get_mut().get_mut().link = link.clone();
}

pub async fn write_msg(w: &mut Writer, msg: &Msg) -> Result<()> {
    w.write_all(&frame(0, msg)).await?;
    w.flush().await?;
    Ok(())
}

pub async fn write_hello(send: &mut quinn::SendStream, msg: &Msg) -> Result<()> {
    send.write_all(&frame(0, msg)).await?;
    Ok(())
}

pub async fn read_hello(recv: &mut quinn::RecvStream) -> Result<Msg> {
    let mut len = [0u8; 4];
    recv.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    if !(8..=256).contains(&len) {
        bail!("неверное приветствие");
    }
    let mut buf = vec![0; len];
    recv.read_exact(&mut buf).await?;
    Ok(postcard::from_bytes(&buf[8..])?)
}

pub async fn read_msg(r: &mut Reader) -> Result<(u64, Msg)> {
    read_limited(r, 16 << 20).await
}

async fn read_limited(r: &mut Reader, max: usize) -> Result<(u64, Msg)> {
    let len = r.read_u32().await? as usize;
    if !(8..=max).contains(&len) {
        bail!("неверная длина кадра");
    }
    let seq = r.read_u64().await?;
    // Растим буфер по мере приёма: незнакомец не может заставить выделить 16 МБ заранее.
    let mut body = Vec::new();
    r.take(len as u64 - 8).read_to_end(&mut body).await?;
    Ok((seq, postcard::from_bytes(&body)?))
}

impl Link {
    pub fn new() -> Arc<Link> {
        Arc::new(Link {
            out: Default::default(),
            chunks: Default::default(),
            min_rtt: AtomicU64::new(u64::MAX),
            wake: Notify::new(),
            start: Instant::now(),
            last_rx: AtomicU64::new(0),
            got: Default::default(),
            rtt_ms: Default::default(),
            rx_bytes: Default::default(),
            tx_bytes: Default::default(),
            peer_queued: Default::default(),
            window: AtomicU64::new(64 * 1024),
            max_frame: AtomicU64::new(16 << 20),
            peer_mc: Default::default(),
            connected: Default::default(),
            conn: Default::default(),
            voice: Default::default(),
        })
    }

    pub fn streams(self: &Arc<Self>, send: quinn::SendStream, recv: quinn::RecvStream) -> (Writer, Reader) {
        let counted = Counted { inner: recv, link: self.clone() };
        (ZstdEncoder::with_quality(send, Level::Precise(11)), ZstdDecoder::new(BufReader::new(counted)))
    }

    /// Принимает ли собеседник датаграммы (старый сервер — нет).
    pub fn has_datagrams(&self) -> bool {
        self.conn.lock().unwrap().as_ref().is_some_and(|c| c.max_datagram_size().is_some())
    }
    /// Без гарантии доставки: не прошло — значит потерялось.
    pub fn send_datagram(&self, data: &[u8]) {
        if let Some(c) = self.conn.lock().unwrap().as_ref() {
            let _ = c.send_datagram(data.to_vec().into());
        }
    }
    /// Новый получатель датаграмм; прежний отключается.
    pub fn datagrams(&self) -> mpsc::Receiver<Vec<u8>> {
        let (tx, rx) = mpsc::channel(64);
        *self.voice.lock().unwrap() = Some(tx);
        rx
    }

    fn ms(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }
    pub fn touch(&self) {
        self.last_rx.store(self.ms(), Relaxed);
    }
    pub fn silence(&self) -> Duration {
        Duration::from_millis(self.ms().saturating_sub(self.last_rx.load(Relaxed)))
    }
    /// Соединение есть и данные недавно приходили.
    pub fn healthy(&self) -> bool {
        self.connected.load(Relaxed) && self.silence() < Duration::from_secs(4)
    }
    /// Сколько байт ещё не подтверждено собеседником.
    pub fn backlog(&self) -> usize {
        self.out.lock().unwrap().bytes
    }

    fn enqueue(&self, f: impl FnOnce(&mut Outbox)) {
        f(&mut self.out.lock().unwrap());
        self.wake.notify_one();
    }

    /// Срочное сообщение: обгоняет все ещё не отправленные чанки.
    pub fn send(&self, msg: Msg) {
        let f = frame(0, &msg);
        self.enqueue(|o| {
            o.bytes += f.len();
            o.high.push_back(f);
        });
    }

    /// Чанк: уходит, когда нет ничего срочного. Более старая копия заменяется.
    pub fn send_chunk(&self, key: Key, body: Vec<u8>) {
        self.drop_chunk(key);
        self.enqueue(|o| {
            o.bytes += body.len();
            o.low.push(Pending { key, body, after: Vec::new() });
        });
    }

    /// Изменение внутри чанка: не должно обогнать сам чанк.
    pub fn send_after(&self, key: Key, msg: Msg) {
        let f = frame(0, &msg);
        self.enqueue(|o| {
            o.bytes += f.len();
            match o.low.iter_mut().find(|p| p.key == key) {
                Some(p) => p.after.push(f),
                None => o.high.push_back(f),
            }
        });
    }

    /// Игра выгрузила чанк раньше, чем он ушёл: слать его незачем.
    pub fn drop_chunk(&self, key: Key) {
        self.enqueue(|o| {
            if let Some(i) = o.low.iter().position(|p| p.key == key) {
                o.bytes -= o.low.remove(i).len();
            }
        });
    }

    /// Смена мира: чанки старого мира больше не нужны.
    pub fn drop_all_chunks(&self) {
        self.enqueue(|o| {
            let n: usize = o.low.drain(..).map(|p| p.len()).sum();
            o.bytes -= n;
        });
    }

    pub fn set_center(&self, center: Key) {
        self.enqueue(|o| o.center = center);
    }

    pub fn set_known(&self, known: HashSet<u64>) {
        self.enqueue(|o| o.known = known);
    }

    pub fn waiting_chunks(&self) -> usize {
        self.out.lock().unwrap().low.len()
    }

    fn control(&self, msg: Msg) {
        self.out.lock().unwrap().control.push(frame(0, &msg));
        self.wake.notify_one();
    }

    pub fn ack(&self, seq: u64) {
        let mut o = self.out.lock().unwrap();
        while o.sent.front().is_some_and(|f| f.0 <= seq) {
            let f = o.sent.pop_front().unwrap();
            o.bytes = o.bytes.saturating_sub(f.1.len());
            o.sent_bytes -= f.1.len();
        }
        drop(o);
        self.wake.notify_one();
    }

    async fn writer(&self, mut w: Writer, peer_got: u64) -> Result<()> {
        self.ack(peer_got);
        let mut cursor = peer_got;
        let mut acked = peer_got.wrapping_add(u64::MAX); // заведомо другое значение
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        let mut ticks = 0u32;
        self.out.lock().unwrap().control.clear();
        loop {
            // Служебные кадры всегда идут вперёд данных.
            let (control, data) = {
                let mut o = self.out.lock().unwrap();
                let control = std::mem::take(&mut o.control);
                let window = self.window.load(Relaxed) as usize;
                (control, o.next(cursor, window, &self.chunks))
            };
            let idle = data.is_none();
            let mut wrote = false;
            for f in control {
                w.write_all(&f).await?;
                wrote = true;
            }
            if let Some((seq, f)) = data {
                w.write_all(&f).await?;
                cursor = seq;
                wrote = true;
            }
            if wrote {
                w.flush().await?;
            }
            if idle {
                tokio::select! {
                    _ = self.wake.notified() => {}
                    _ = tick.tick() => {
                        ticks += 1;
                        if ticks % 5 == 0 {
                            self.control(Msg::Ping(self.ms()));
                        }
                    }
                }
            }
            let got = self.got.load(Relaxed);
            if got != acked {
                acked = got;
                self.control(Msg::Ack(got));
            }
        }
    }

    async fn reader(&self, mut r: Reader, tx: mpsc::UnboundedSender<Msg>, mc: &AtomicBool) -> Result<()> {
        let max = self.max_frame.load(Relaxed);
        let mut period = (Instant::now(), 0usize);
        loop {
            let (seq, msg) = read_limited(&mut r, max as usize).await?;
            // Сервер (маленький max) ограничивает и поток от клиента: защита от флуда.
            if max < 16 << 20 {
                if period.0.elapsed() > Duration::from_secs(10) {
                    period = (Instant::now(), 0);
                }
                period.1 += match &msg {
                    Msg::Packet(p) => p.len() + 256,
                    Msg::Manifest(m) => m.len() * 8,
                    _ => 64,
                };
                if period.1 > 8 << 20 {
                    bail!("клиент шлёт слишком много данных");
                }
            }
            match msg {
                Msg::Ping(time) => self.control(Msg::Pong { time, queued: self.backlog() as u64, mc: mc.load(Relaxed) }),
                Msg::Pong { time, queued, mc } => {
                    let rtt = self.ms().saturating_sub(time).max(1);
                    self.rtt_ms.store(rtt, Relaxed);
                    // Пинг стоит в той же очереди, что и чанки: вырос — шлём меньше, нет — больше.
                    let min = self.min_rtt.fetch_min(rtt, Relaxed).min(rtt);
                    let w = self.window.load(Relaxed);
                    let w = if rtt < min + 350 { w + w / 4 } else { w - w / 4 };
                    self.window.store(w.clamp(24 * 1024, 768 * 1024), Relaxed);
                    self.peer_queued.store(queued, Relaxed);
                    self.peer_mc.store(mc, Relaxed);
                }
                Msg::Ack(n) => self.ack(n),
                msg if seq > self.got.load(Relaxed) => {
                    self.got.store(seq, Relaxed);
                    if tx.send(msg).is_err() {
                        bail!("сессия закрыта");
                    }
                    self.wake.notify_one();
                }
                _ => {}
            }
        }
    }

    /// Обслуживает одно соединение, пока оно живо. `mc` — состояние связи с Minecraft (для Pong).
    pub async fn drive(&self, conn: &quinn::Connection, w: Writer, r: Reader, peer_got: u64,
                       tx: mpsc::UnboundedSender<Msg>, mc: Arc<AtomicBool>) -> anyhow::Error {
        self.touch();
        self.connected.store(true, Relaxed);
        *self.conn.lock().unwrap() = Some(conn.clone());
        let datagrams = async {
            while let Ok(d) = conn.read_datagram().await {
                if let Some(tx) = self.voice.lock().unwrap().as_ref() {
                    let _ = tx.try_send(d.to_vec());
                }
            }
            std::future::pending::<Option<anyhow::Error>>().await
        };
        let watchdog = async {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                self.tx_bytes.store(conn.stats().udp_tx.bytes, Relaxed);
                if self.silence() > STALL {
                    break;
                }
            }
        };
        let err = tokio::select! {
            e = self.writer(w, peer_got) => e.err(),
            e = self.reader(r, tx, &mc) => e.err(),
            e = datagrams => e,
            _ = watchdog => Some(anyhow::anyhow!("нет данных {} с", STALL.as_secs())),
        };
        self.connected.store(false, Relaxed);
        conn.close(0u32.into(), b"reconnect");
        err.unwrap_or_else(|| anyhow::anyhow!("соединение закрыто"))
    }
}
