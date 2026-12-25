//! Локальный «сервер» для игры и UDP-соединение с серверной частью.
use anyhow::{anyhow, bail, Result};
use polarcord_common::{chunk_hash, link, link::Link, mc, net, now, Ids, Msg, Part};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::net::{tcp::OwnedWriteHalf, TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

const CACHE_LIMIT: usize = 32 << 20;
type Pieces = Arc<Mutex<HashMap<u64, Vec<u8>>>>;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct Settings {
    /// Какие встроенные данные уже применены: правки пользователя живут до новой сборки.
    pub built: String,
    pub server: String,
    pub password: String,
    pub local_port: u16,
    pub view_distance: u8,
    pub action_bar: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Settings { built: String::new(), server: "example.com:25580".into(), password: String::new(), local_port: 25599, view_distance: 8, action_bar: true }
    }
}

#[derive(Clone, Copy, Default, PartialEq)]
pub enum Stage {
    #[default]
    WaitGame,
    Login,
    Loading,
    Playing,
}

/// Всё, что показывает окно.
#[derive(Default)]
pub struct Status {
    /// Лицензионный ник и UUID, если выполнен вход Microsoft.
    pub account: Option<(String, [u8; 16])>,
    pub token: String,
    pub running: bool,
    pub stage: Stage,
    pub nick: String,
    pub link: Option<Arc<Link>>,
    pub link_note: String,
    pub timeout: u64,
    pub loaded: HashSet<[u8; 8]>,
    pub view: u32,
    pub last_chunk: Option<Instant>,
    pub from_net: u64,
    pub from_cache: u64,
    pub net_bytes: u64,
    pub cache_bytes: u64,
    pub log: VecDeque<String>,
}

pub type Shared = Arc<Mutex<Status>>;

pub fn log(st: &Shared, s: impl AsRef<str>) {
    let line = format!("[{}] {}", now(), s.as_ref());
    polarcord_common::log_to_file("polarcord-client.log", &line);
    println!("{line}");
    let mut g = st.lock().unwrap();
    g.log.push_back(line);
    if g.log.len() > 300 {
        g.log.pop_front();
    }
}

pub async fn run(cfg: Settings, st: Shared) {
    if let Err(e) = listen(&cfg, &st).await {
        log(&st, format!("Ошибка: {e}"));
    }
    st.lock().unwrap().running = false;
}

async fn listen(cfg: &Settings, st: &Shared) -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", cfg.local_port)).await
        .map_err(|e| anyhow!("порт {} занят: {e}", cfg.local_port))?;
    log(st, format!("Готово. Добавьте в Minecraft сервер 127.0.0.1:{}", cfg.local_port));
    let mut incoming = JoinSet::new();
    let mut session = JoinSet::new();
    loop {
        tokio::select! {
            a = listener.accept() => {
                let (stream, _) = a?;
                incoming.spawn(greet(stream));
            }
            Some(r) = incoming.join_next() => {
                let Ok(Ok(Some(game))) = r else { continue };
                session.shutdown().await;
                let (cfg, st) = (cfg.clone(), st.clone());
                session.spawn(async move {
                    if let Err(e) = play(game, &cfg, &st).await {
                        log(&st, format!("Игра отключена: {e}"));
                    }
                    let mut g = st.lock().unwrap();
                    g.stage = Stage::WaitGame;
                    g.link = None;
                    g.link_note.clear();
                    g.loaded.clear();
                });
            }
        }
    }
}

struct Game {
    r: BufReader<tokio::net::tcp::OwnedReadHalf>,
    w: OwnedWriteHalf,
    protocol: i32,
    name: String,
    uuid: [u8; 16],
}

/// Handshake: пинг из списка серверов отвечаем сами, для входа узнаём ник.
async fn greet(stream: TcpStream) -> Result<Option<Game>> {
    stream.set_nodelay(true)?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    let step = Duration::from_secs(10);
    let p = tokio::time::timeout(step, mc::read_packet(&mut r, false)).await??;
    let (_, mut b) = mc::split(&p)?;
    let protocol = mc::varint(&mut b)?;
    mc::string(&mut b)?;
    mc::take(&mut b, 2)?;
    if mc::varint(&mut b)? == 1 {
        loop {
            let p = tokio::time::timeout(step, mc::read_packet(&mut r, false)).await??;
            if p.first() == Some(&0) {
                let json = format!(r#"{{"version":{{"name":"Polarcord","protocol":{protocol}}},"players":{{"max":1,"online":0}},"description":{{"text":"Polarcord: прокси запущен"}}}}"#);
                let mut s = Vec::new();
                mc::put_str(&mut s, &json);
                mc::write_packet(&mut w, &mc::packet(0, &s), None).await?;
            } else {
                mc::write_packet(&mut w, &p, None).await?;
                return Ok(None);
            }
        }
    }
    let p = tokio::time::timeout(step, mc::read_packet(&mut r, false)).await??;
    let (_, mut b) = mc::split(&p)?;
    let name = mc::string(&mut b)?;
    let uuid = mc::take(&mut b, 16)?.try_into()?;
    Ok(Some(Game { r, w, protocol, name, uuid }))
}

enum Ev {
    /// Открыта новая сессия на сервере (первая или после долгого обрыва).
    Session(Arc<Link>, Box<Ids>),
    Msg(Msg),
    Fatal(String),
}

/// Держит UDP-связь: переподключается бесконечно и по возможности продолжает ту же сессию.
async fn connector(cfg: Settings, st: Shared, name: String, uuid: [u8; 16], protocol: i32,
                   manifest: Pieces, ev: mpsc::UnboundedSender<Ev>) {
    let mut link = Link::new();
    let mut session = None;
    let mut last_error = String::new();
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        st.lock().unwrap().link_note = format!("Подключение к {} (попытка {attempt})", cfg.server);
        let result: Result<anyhow::Error> = async {
            let (_endpoint, conn) = net::connect(&cfg.server, Duration::from_secs(6)).await?;
            st.lock().unwrap().link_note = "UDP есть, проверка пароля".into();
            let (mut send, recv) = conn.open_bi().await?;
            let auth = *net::proof(&conn, &cfg.password, "client")?.as_bytes();
            let licensed = st.lock().unwrap().account.as_ref().is_some_and(|a| a.0 == name);
            link::write_hello(&mut send, &Msg::Hello { auth, name: name.clone(), uuid, protocol, session, got: link.got.load(Relaxed), licensed }).await?;
            let (w, mut r) = link.streams(send, recv);
            let (_, welcome) = tokio::time::timeout(Duration::from_secs(10), link::read_msg(&mut r)).await??;
            let (proof, id, resumed, got, ids, timeout) = match welcome {
                Msg::Welcome { proof, session, resumed, got, ids, timeout } => (proof, session, resumed, got, ids, timeout),
                Msg::Refused(why) => {
                    let _ = ev.send(Ev::Fatal(why.clone()));
                    bail!(why);
                }
                _ => bail!("неожиданный ответ сервера"),
            };
            if blake3::Hash::from(proof) != net::proof(&conn, &cfg.password, "server")? {
                bail!("сервер не подтвердил знание пароля");
            }
            st.lock().unwrap().timeout = timeout;
            if !resumed {
                link = Link::new();
                link::rebind(&mut r, &link);
                // Список кэша идёт первым сообщением новой сессии.
                link.send(Msg::Manifest(manifest.lock().unwrap().keys().copied().collect()));
                let _ = ev.send(Ev::Session(link.clone(), Box::new(ids)));
            }
            session = Some(id);
            st.lock().unwrap().link = Some(link.clone());
            st.lock().unwrap().link_note.clear();
            log(&st, if resumed { "Связь восстановлена, игра продолжается" } else { "Соединение установлено, открыта сессия" });
            attempt = 0;
            last_error.clear();
            let (tx, mut rx) = mpsc::unbounded_channel();
            let ev2 = ev.clone();
            let forward = tokio::spawn(async move {
                while let Some(m) = rx.recv().await {
                    let _ = ev2.send(Ev::Msg(m));
                }
            });
            let e = link.drive(&conn, w, r, got, tx, Arc::new(AtomicBool::new(true))).await;
            // Всё, что успело прийти до разрыва, должно дойти до игры до следующей сессии.
            let _ = forward.await;
            Ok(e)
        }.await;
        let e = result.unwrap_or_else(|e| e).to_string();
        if e != last_error {
            log(&st, format!("Нет связи с сервером: {e}"));
            last_error = e;
        }
        tokio::time::sleep(Duration::from_millis(1000)).await;
    }
}

/// Кэш кусочков чанков: один файл из записей «длина + данные».
struct Cache {
    file: std::fs::File,
    known: Pieces,
}

impl Cache {
    /// Лишнее (самое старое) отрезается только здесь, до отправки списка серверу.
    fn open(server: &str) -> Result<Cache> {
        let safe: String = server.chars().map(|c| if c.is_ascii_alphanumeric() || c == '.' { c } else { '_' }).collect();
        let dir = PathBuf::from("chunk-cache").join(safe);
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("pieces.bin");
        let data = std::fs::read(&path).unwrap_or_default();
        let mut rest = &data[..];
        let mut records = Vec::new();
        while rest.len() >= 4 {
            let n = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            let Some(body) = rest.get(4..4 + n) else { break };
            records.push(body);
            rest = &rest[4 + n..];
        }
        let mut total = 0;
        let keep = records.iter().rev().take_while(|r| {
            total += r.len();
            total <= CACHE_LIMIT
        }).count();
        let mut clean = Vec::new();
        let mut known = HashMap::new();
        for r in &records[records.len() - keep..] {
            clean.extend_from_slice(&(r.len() as u32).to_le_bytes());
            clean.extend_from_slice(r);
            known.insert(chunk_hash(r), r.to_vec());
        }
        if clean.len() != data.len() {
            std::fs::write(&path, clean)?;
        }
        let file = std::fs::File::options().create(true).append(true).open(path)?;
        Ok(Cache { file, known: Arc::new(Mutex::new(known)) })
    }

    /// Собирает пакет чанка; возвращает его и число байт (из сети, из кэша).
    fn build(&mut self, parts: Vec<Part>) -> Result<(Vec<u8>, u64, u64)> {
        use std::io::Write;
        let mut known = self.known.lock().unwrap();
        let (mut body, mut net, mut cached) = (Vec::new(), 0, 0);
        for part in parts {
            match part {
                Part::Ref(h) => {
                    let piece = known.get(&h).ok_or_else(|| anyhow!("в кэше нет куска чанка — зайдите в игру снова"))?;
                    cached += piece.len() as u64;
                    body.extend_from_slice(piece);
                }
                Part::New(piece) => {
                    net += piece.len() as u64;
                    body.extend_from_slice(&piece);
                    let mut record = (piece.len() as u32).to_le_bytes().to_vec();
                    record.extend_from_slice(&piece);
                    self.file.write_all(&record)?;
                    known.insert(chunk_hash(&piece), piece);
                }
            }
        }
        Ok((body, net, cached))
    }
}

struct Proxy<'a> {
    cfg: &'a Settings,
    st: &'a Shared,
    w: OwnedWriteHalf,
    ids: Ids,
    link: Option<Arc<Link>>,
    cache: Cache,
    /// Игра ещё в фазе входа (до login_acknowledged).
    login_sent: bool,
    in_login: bool,
    /// Фаза игры по направлениям: false = конфигурация.
    to_game_play: bool,
    from_game_play: bool,
    /// Мы сами попросили игру перезайти в конфигурацию (новая сессия).
    reconfiguring: bool,
    pending: VecDeque<Msg>,
    client_info: Option<Vec<u8>>,
    /// Незавершённая пачка (bundle): игре отдаётся только целиком.
    bundle: Option<Vec<Vec<u8>>>,
}

impl Proxy<'_> {
    async fn game(&mut self, p: &[u8]) -> Result<()> {
        mc::write_packet(&mut self.w, p, None).await
    }
    fn server(&self, p: Vec<u8>) {
        if let Some(l) = &self.link {
            l.send(Msg::Packet(p));
        }
    }
    fn stage(&self, s: Stage) {
        self.st.lock().unwrap().stage = s;
    }

    async fn from_server(&mut self, msg: Msg) -> Result<()> {
        // Проверку лицензии не откладываем: без неё сервер не начнёт вход.
        if let Msg::Verify(server_id) = &msg {
            let (server_id, st, link) = (server_id.clone(), self.st.clone(), self.link.clone());
            let (token, account) = {
                let g = st.lock().unwrap();
                (g.token.clone(), g.account.clone())
            };
            tokio::task::spawn_blocking(move || {
                log(&st, "Подтверждаю лицензию у Mojang…");
                let result = account.ok_or_else(|| anyhow!("вход Microsoft не выполнен"))
                    .and_then(|a| crate::account::join(&token, a.1, &server_id));
                match &result {
                    Ok(()) => log(&st, "Лицензия подтверждена"),
                    Err(e) => log(&st, format!("Ошибка: {e}")),
                }
                if let Some(link) = link {
                    link.send(Msg::Verified(result.is_ok()));
                }
            });
            return Ok(());
        }
        // Пока игра не готова принимать, копим по порядку.
        if (self.in_login && self.login_sent) || self.reconfiguring {
            if !matches!(msg, Msg::Closed(_)) {
                self.pending.push_back(msg);
                return Ok(());
            }
        }
        match msg {
            Msg::LoginOk(mut body) => {
                if self.in_login {
                    *body.last_mut().ok_or_else(|| anyhow!("пустой ответ входа"))? = 0; // без сжатия: это localhost
                    self.game(&mc::packet(2, &body)).await?;
                    self.login_sent = true;
                }
            }
            Msg::Packet(p) => self.deliver(p).await?,
            Msg::Chunk(parts) => {
                let (body, net, cached) = self.cache.build(parts)?;
                {
                    let mut g = self.st.lock().unwrap();
                    // «из кэша» — чанк, у которого из сети пришло меньше четверти.
                    if net * 3 < cached { g.from_cache += 1 } else { g.from_net += 1 }
                    g.net_bytes += net;
                    g.cache_bytes += cached;
                }
                self.deliver(mc::packet(self.ids.chunk, &body)).await?;
            }
            Msg::Closed(why) => {
                let text = format!("Polarcord: {why}");
                if self.in_login {
                    let mut s = Vec::new();
                    mc::put_str(&mut s, &format!("{{\"text\":\"{}\"}}", text.replace(['"', '\\'], " ")));
                    self.game(&mc::packet(0, &s)).await?;
                } else {
                    let id = if self.to_game_play { self.ids.disconnect } else { self.ids.cfg_disconnect };
                    self.game(&mc::packet(id, &mc::nbt_text(&text))).await?;
                }
                bail!(why);
            }
            _ => {}
        }
        Ok(())
    }

    /// Пакет сервера, предназначенный игре: следим за фазой и прогрессом чанков.
    async fn deliver(&mut self, p: Vec<u8>) -> Result<()> {
        let (id, body) = mc::split(&p)?;
        let ids = &self.ids;
        if !self.to_game_play {
            if id == ids.cfg_finish {
                self.to_game_play = true;
            }
        } else if id == ids.start_config {
            self.to_game_play = false;
            self.st.lock().unwrap().loaded.clear();
        } else {
            let mut g = self.st.lock().unwrap();
            if id == ids.chunk && body.len() >= 8 {
                // В пакете чанка x, z; в пакете выгрузки — одно число (z, x).
                let mut key = [0; 8];
                key[..4].copy_from_slice(&body[4..8]);
                key[4..].copy_from_slice(&body[..4]);
                g.loaded.insert(key);
                g.last_chunk = Some(Instant::now());
            } else if id == ids.forget_chunk && body.len() >= 8 {
                g.loaded.remove(&body[..8]);
            } else if id == ids.respawn {
                g.loaded.clear();
            } else if id == ids.view_distance {
                g.view = mc::varint(&mut &body[..])? as u32;
            } else if id == ids.login {
                g.loaded.clear();
                g.view = login_view_distance(body).unwrap_or(g.view);
                g.stage = Stage::Playing;
            }
        }
        // ID 0 в фазе игры — границы bundle. Разрыв внутри пачки не должен доходить до игры.
        if self.to_game_play && id == 0 {
            match self.bundle.take() {
                None => self.bundle = Some(vec![p]),
                Some(packets) => {
                    for q in packets.iter().chain([&p]) {
                        self.game(q).await?;
                    }
                }
            }
            return Ok(());
        }
        match &mut self.bundle {
            Some(packets) => packets.push(p),
            None => self.game(&p).await?,
        }
        Ok(())
    }

    /// Ограничивает дальность прорисовки в client_information: меньше чанков — меньше трафика.
    fn limit_view(&self, body: &[u8]) -> Vec<u8> {
        let mut out = body.to_vec();
        let mut b = body;
        if mc::string(&mut b).is_ok() && !b.is_empty() {
            let at = body.len() - b.len();
            out[at] = out[at].min(self.cfg.view_distance);
        }
        out
    }

    async fn from_game(&mut self, p: Vec<u8>) -> Result<()> {
        let (id, body) = mc::split(&p)?;
        if self.in_login {
            if id == 3 {
                self.in_login = false;
                self.stage(Stage::Loading);
                log(self.st, "Игра вошла, загружается мир");
                while let Some(m) = self.pending.pop_front() {
                    self.from_server(m).await?;
                }
            }
            return Ok(()); // ответы на наши «подождите» остаются здесь
        }
        let ids = self.ids.clone();
        if !self.from_game_play {
            if id == ids.s_cfg_keepalive {
                return Ok(());
            }
            if id == ids.s_cfg_info {
                let info = self.limit_view(body);
                self.client_info = Some(info.clone());
                self.server(mc::packet(id, &info));
                return Ok(());
            }
            if id == ids.s_cfg_finish {
                self.from_game_play = true;
            }
        } else {
            if id == ids.s_config_ack {
                self.from_game_play = false;
                self.stage(Stage::Loading);
                if self.reconfiguring {
                    self.reconfiguring = false;
                    if let Some(info) = self.client_info.clone() {
                        self.server(mc::packet(ids.s_cfg_info, &info));
                    }
                    while let Some(m) = self.pending.pop_front() {
                        self.from_server(m).await?;
                    }
                    return Ok(());
                }
            } else if self.reconfiguring || id == ids.s_keepalive || id == ids.s_batch_received {
                return Ok(());
            } else if id == ids.s_info {
                let info = self.limit_view(body);
                self.client_info = Some(info.clone());
                self.server(mc::packet(id, &info));
                return Ok(());
            } else if (ids.s_move_first..=ids.s_move_last).contains(&id)
                && self.link.as_ref().is_some_and(|l| !l.healthy())
            {
                return Ok(()); // без связи движения не копим, чтобы потом не «проигрывать» их пачкой
            }
        }
        self.server(p);
        Ok(())
    }

    async fn new_session(&mut self, link: Arc<Link>, ids: Ids) -> Result<()> {
        let again = self.link.replace(link).is_some();
        self.ids = ids;
        self.pending.clear();
        self.bundle = None;
        if again && !self.in_login {
            log(self.st, "Сервер открыл новую сессию: перезагружаем мир, не выходя из игры");
            self.stage(Stage::Loading);
            if self.to_game_play && !self.reconfiguring {
                self.game(&mc::packet(self.ids.start_config, &[])).await?;
                self.to_game_play = false;
                self.reconfiguring = true;
                self.st.lock().unwrap().loaded.clear();
            }
        }
        Ok(())
    }

    /// Раз в секунду: не даём игре уйти по таймауту и показываем состояние связи.
    async fn tick(&mut self, n: u32, was_lost: &mut bool) -> Result<()> {
        if n % 8 == 0 {
            if self.in_login {
                if !self.login_sent {
                    let mut q = Vec::new();
                    mc::put_varint(&mut q, n as i32);
                    mc::put_str(&mut q, "polarcord:wait");
                    self.game(&mc::packet(4, &q)).await?;
                }
            } else {
                let id = if self.to_game_play { self.ids.keepalive } else { self.ids.cfg_keepalive };
                self.game(&mc::packet(id, &(n as i64).to_be_bytes())).await?;
            }
        }
        let lost = self.link.as_ref().is_some_and(|l| !l.healthy());
        if self.cfg.action_bar && !self.in_login && self.to_game_play && (lost || *was_lost) {
            let text = match &self.link {
                Some(l) if lost => format!("Нет связи с сервером {} с — ждём…", l.silence().as_secs()),
                _ => "Связь восстановлена".into(),
            };
            self.game(&mc::packet(self.ids.action_bar, &mc::nbt_text(&text))).await?;
        }
        *was_lost = lost;
        Ok(())
    }
}

/// Дальность прорисовки из пакета login (play).
fn login_view_distance(mut b: &[u8]) -> Result<u32> {
    mc::take(&mut b, 5)?;
    for _ in 0..mc::varint(&mut b)? {
        mc::string(&mut b)?;
    }
    mc::varint(&mut b)?;
    Ok(mc::varint(&mut b)? as u32)
}

async fn play(game: Game, cfg: &Settings, st: &Shared) -> Result<()> {
    let Game { r, w, protocol, name, uuid } = game;
    let (name, uuid) = st.lock().unwrap().account.clone().unwrap_or((name, uuid));
    log(st, format!("Игра подключилась, ник: {name} (протокол {protocol})"));
    {
        let mut g = st.lock().unwrap();
        g.nick = name.clone();
        g.stage = Stage::Login;
        (g.from_net, g.from_cache, g.net_bytes, g.cache_bytes) = (0, 0, 0, 0);
    }
    let cache = Cache::open(&cfg.server)?;
    log(st, format!("Сохранено кусочков карты на компьютере: {}", cache.known.lock().unwrap().len()));

    let mut tasks = JoinSet::new();
    let (ev_tx, mut ev) = mpsc::unbounded_channel();
    tasks.spawn(connector(cfg.clone(), st.clone(), name, uuid, protocol, cache.known.clone(), ev_tx));
    let (game_tx, mut from_game) = mpsc::channel(256);
    tasks.spawn(mc::pump(r, false, game_tx));

    let mut p = Proxy {
        cfg, st, w, ids: Ids::default(), link: None, cache,
        login_sent: false, in_login: true, to_game_play: false, from_game_play: false,
        reconfiguring: false, pending: VecDeque::new(), client_info: None, bundle: None,
    };
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let (mut n, mut was_lost) = (0u32, false);
    let started = Instant::now();
    let result = loop {
        let step = tokio::select! {
            e = ev.recv() => match e {
                Some(Ev::Msg(m)) => p.from_server(m).await,
                Some(Ev::Session(link, ids)) => p.new_session(link, *ids).await,
                Some(Ev::Fatal(why)) => p.from_server(Msg::Closed(why)).await,
                None => Err(anyhow!("соединение остановлено")),
            },
            g = from_game.recv() => match g {
                Some(packet) => p.from_game(packet).await,
                None => Err(anyhow!("игрок вышел (через {} мин)", started.elapsed().as_secs() / 60)),
            },
            _ = tick.tick() => {
                n += 1;
                p.tick(n, &mut was_lost).await
            }
        };
        if let Err(e) = step {
            break Err(e);
        }
    };
    // Сообщаем серверу о выходе, чтобы персонаж не стоял до таймаута.
    if let Some(l) = &p.link {
        l.send(Msg::Closed("игрок вышел".into()));
        for _ in 0..20 {
            if l.backlog() == 0 || !l.healthy() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    result
}
