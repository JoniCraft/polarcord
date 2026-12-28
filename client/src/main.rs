//! Polarcord — окно клиента.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
mod account;
mod cache;
mod proxy;
mod secret;

use eframe::egui::{self, Color32, RichText, Sense, Stroke, Vec2};
use polarcord_common::link::Link;
use proxy::{Settings, Shared, Stage};
use std::collections::VecDeque;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

const OK: Color32 = Color32::from_rgb(92, 184, 92);
const WAIT: Color32 = Color32::from_rgb(232, 176, 56);
const BAD: Color32 = Color32::from_rgb(214, 80, 72);
const OFF: Color32 = Color32::from_rgb(120, 120, 128);

// Задаются при сборке. Есть POLARCORD_SERVER — клиент «готовый»: адрес скрыт под шестерёнкой.
const SERVER: Option<&str> = option_env!("POLARCORD_SERVER");
const PASSWORD: Option<&str> = option_env!("POLARCORD_PASSWORD");
const PORT: Option<&str> = option_env!("POLARCORD_PORT");

/// Папка данных в профиле пользователя: права администратора не нужны.
fn data_dir() -> Option<std::path::PathBuf> {
    let var = |name: &str| std::env::var_os(name).map(std::path::PathBuf::from).filter(|p| p.is_absolute());
    let base = if cfg!(windows) {
        // Local, а не Roaming: токен входа и кэш карты не должны уезжать на другие компьютеры.
        var("LOCALAPPDATA")
    } else if cfg!(target_os = "macos") {
        var("HOME").map(|h| h.join("Library/Application Support"))
    } else {
        var("XDG_DATA_HOME").or_else(|| var("HOME").map(|h| h.join(".local/share")))
    };
    Some(base?.join("polarcord"))
}

/// Делает папку данных текущей: настройки, токен, журнал и кэш открываются по относительным путям.
fn enter_data_dir() -> std::io::Result<()> {
    let dir = data_dir().ok_or_else(|| std::io::Error::other("не найдена папка пользователя"))?;
    std::fs::create_dir_all(&dir)?;
    // В Linux и macOS закрываем папку от других пользователей; в Windows это делают права профиля.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    std::env::set_current_dir(dir)
}

fn main() -> eframe::Result {
    // До любых обращений к файлам. Если папка недоступна, не пишем токен куда попало.
    if let Err(e) = enter_data_dir() {
        eprintln!("Polarcord: не удалось открыть папку данных: {e}");
        std::process::exit(1);
    }
    // Разросшийся кэш карты от прошлых версий ужимается сразу, для всех серверов.
    cache::cleanup(std::path::Path::new("chunk-cache"));
    // Без окна (для отладки): настройки берутся из client.toml, журнал идёт в консоль.
    if std::env::args().any(|a| a == "--headless") {
        let app = App::new();
        app.rt.block_on(proxy::run(app.cfg.clone(), app.st.clone()));
        return Ok(());
    }
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([760.0, 660.0]).with_min_inner_size([560.0, 480.0]),
        ..Default::default()
    };
    eframe::run_native("Polarcord", options, Box::new(|cc| {
        theme(&cc.egui_ctx);
        let mut app = App::new();
        // --start: сразу запустить прокси с сохранёнными настройками.
        if std::env::args().any(|a| a == "--start") {
            app.start();
        }
        Ok(Box::new(app))
    }))
}

struct App {
    rt: tokio::runtime::Runtime,
    cfg: Settings,
    gear: bool,
    account: account::Shared,
    /// Открыто окно входа; `opened` — браузер уже запущен.
    popup: bool,
    opened: bool,
    st: Shared,
    task: Option<tokio::task::JoinHandle<()>>,
    sampled: Instant,
    bytes: (u64, u64),
    speed: (f32, f32),
    pings: VecDeque<Option<u64>>,
}

impl App {
    fn new() -> App {
        let mut cfg: Settings = std::fs::read_to_string("client.toml").ok().and_then(|s| toml::from_str(&s).ok()).unwrap_or_default();
        if let Some(server) = SERVER {
            let built = blake3::hash(format!("{server}\n{PASSWORD:?}\n{PORT:?}").as_bytes()).to_string();
            if cfg.built != built {
                cfg.built = built;
                cfg.server = server.into();
                if let Some(p) = PASSWORD {
                    cfg.password = p.into();
                }
                if let Some(p) = PORT.and_then(|p| p.parse().ok()) {
                    cfg.local_port = p;
                }
            }
        }
        let account: account::Shared = Default::default();
        account::start(&account, true);
        App {
            gear: false,
            account,
            popup: false,
            opened: false,
            rt: tokio::runtime::Runtime::new().expect("tokio"),
            cfg,
            st: Default::default(),
            task: None,
            sampled: Instant::now(),
            bytes: (0, 0),
            speed: (0.0, 0.0),
            pings: VecDeque::new(),
        }
    }

    fn start(&mut self) {
        if let Ok(s) = toml::to_string(&self.cfg) {
            let _ = std::fs::write("client.toml", s);
        }
        self.st.lock().unwrap().running = true;
        self.task = Some(self.rt.spawn(proxy::run(self.cfg.clone(), self.st.clone())));
    }

    fn stop(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
        }
        let mut s = self.st.lock().unwrap();
        s.running = false;
        s.stage = Stage::WaitGame;
        s.link = None;
        s.link_note.clear();
        s.loaded.clear();
    }

    fn sample(&mut self, link: Option<&Arc<Link>>) {
        let dt = self.sampled.elapsed().as_secs_f32();
        if dt < 1.0 {
            return;
        }
        self.sampled = Instant::now();
        let Some(l) = link else {
            self.pings.clear();
            self.speed = (0.0, 0.0);
            return;
        };
        let now = (l.rx_bytes.load(Relaxed), l.tx_bytes.load(Relaxed));
        self.speed = (now.0.saturating_sub(self.bytes.0) as f32 / dt / 1024.0, now.1.saturating_sub(self.bytes.1) as f32 / dt / 1024.0);
        self.bytes = now;
        self.pings.push_back(l.healthy().then(|| l.rtt_ms.load(Relaxed)));
        if self.pings.len() > 90 {
            self.pings.pop_front();
        }
    }
}

const ACCENT: Color32 = Color32::from_rgb(88, 140, 255);
const CARD: Color32 = Color32::from_rgb(29, 33, 43);
const MUTED: Color32 = Color32::from_rgb(145, 153, 170);

fn theme(ctx: &egui::Context) {
    ctx.set_theme(egui::Theme::Dark);
    let mut v = egui::Visuals::dark();
    v.panel_fill = Color32::from_rgb(17, 19, 26);
    v.extreme_bg_color = Color32::from_rgb(19, 22, 30);
    v.selection.bg_fill = ACCENT;
    ctx.set_visuals(v);
    ctx.style_mut(|s| {
        s.spacing.item_spacing = Vec2::new(8.0, 6.0);
        s.spacing.button_padding = Vec2::new(12.0, 5.0);
    });
}

fn card(ui: &mut egui::Ui, title: &str, add: impl FnOnce(&mut egui::Ui)) {
    egui::Frame::new().fill(CARD).corner_radius(10).inner_margin(10).show(ui, |ui| {
        ui.set_width(ui.available_width());
        if !title.is_empty() {
            ui.label(RichText::new(title).size(12.0).color(MUTED).strong());
        }
        add(ui);
    });
}

fn metric(ui: &mut egui::Ui, title: &str, value: String, unit: &str, color: Color32) {
    card(ui, title, |ui| {
        ui.label(RichText::new(value).size(22.0).color(color).strong());
        ui.label(RichText::new(unit).size(11.0).color(MUTED));
    });
}

/// Цепочка «игра — прокси — сервер — Minecraft»: по живым участкам бегут точки, порванный отмечен крестом.
fn chain(ui: &mut egui::Ui, nodes: [(&str, Color32); 4], lines: [Color32; 3]) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 52.0), Sense::hover());
    let p = ui.painter();
    let t = ui.input(|i| i.time) as f32;
    let x = |i: usize| rect.left() + rect.width() * (i as f32 + 0.5) / 4.0;
    let y = rect.top() + 17.0;
    for (i, c) in lines.iter().enumerate() {
        let (a, b) = (x(i) + 22.0, x(i + 1) - 22.0);
        p.line_segment([egui::pos2(a, y), egui::pos2(b, y)], Stroke::new(3.0_f32, c.gamma_multiply(0.45)));
        if *c == OK || *c == WAIT {
            for k in 0..3 {
                let f = (t * 0.6 + k as f32 / 3.0).fract();
                p.circle_filled(egui::pos2(a + (b - a) * f, y), 3.5, *c);
            }
        } else if *c == BAD {
            p.circle_filled(egui::pos2((a + b) / 2.0, y), 13.0, BAD);
            p.text(egui::pos2((a + b) / 2.0, y), egui::Align2::CENTER_CENTER, "✖", egui::FontId::proportional(16.0), Color32::WHITE);
        }
    }
    for (i, (name, c)) in nodes.iter().enumerate() {
        let at = egui::pos2(x(i), y);
        p.circle_filled(at, 16.0, c.gamma_multiply(0.25));
        p.circle_stroke(at, 16.0, Stroke::new(2.0_f32, *c));
        p.circle_filled(at, 6.5, *c);
        p.text(egui::pos2(x(i), y + 27.0), egui::Align2::CENTER_CENTER, *name, egui::FontId::proportional(13.0), ui.visuals().text_color());
    }
}

/// График пинга за 90 секунд; красные столбики — связи не было.
fn graph(ui: &mut egui::Ui, pings: &VecDeque<Option<u64>>) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 44.0), Sense::hover());
    let p = ui.painter();
    p.rect_filled(rect, 8.0, ui.visuals().extreme_bg_color);
    let max = pings.iter().flatten().copied().max().unwrap_or(0).max(300) as f32;
    let w = rect.width() / 90.0;
    for (i, v) in pings.iter().enumerate() {
        let (h, c) = match v {
            Some(ms) => ((*ms as f32 / max).max(0.05), if *ms < 250 { OK } else { WAIT }),
            None => (1.0, BAD),
        };
        let x = rect.left() + (90 - pings.len() + i) as f32 * w;
        p.rect_filled(egui::Rect::from_min_max(egui::pos2(x, rect.bottom() - h * rect.height()), egui::pos2(x + w - 2.0, rect.bottom())), 2.0, c);
    }
}

/// Карта загруженных чанков вокруг игрока (вид сверху).
fn chunk_map(ui: &mut egui::Ui, loaded: &std::collections::HashSet<[u8; 8]>, radius: i32) {
    let (rect, _) = ui.allocate_exact_size(Vec2::splat(130.0), Sense::hover());
    let p = ui.painter();
    let pos = |k: &[u8; 8]| (i32::from_be_bytes([k[0], k[1], k[2], k[3]]), i32::from_be_bytes([k[4], k[5], k[6], k[7]]));
    // Центр — середина загруженной области.
    let mid = |v: Vec<i32>| v.iter().min().zip(v.iter().max()).map_or(0, |(a, b)| (a + b) / 2);
    let cx = mid(loaded.iter().map(|k| pos(k).0).collect());
    let cz = mid(loaded.iter().map(|k| pos(k).1).collect());
    let n = 2 * radius + 1;
    let cell = rect.width() / n as f32;
    for dx in -radius..=radius {
        for dz in -radius..=radius {
            let mut key = [0; 8];
            key[..4].copy_from_slice(&(cx + dx).to_be_bytes());
            key[4..].copy_from_slice(&(cz + dz).to_be_bytes());
            let color = if loaded.contains(&key) { OK } else { Color32::from_rgb(48, 54, 68) };
            let min = rect.min + Vec2::new((dx + radius) as f32, (dz + radius) as f32) * cell;
            p.rect_filled(egui::Rect::from_min_size(min, Vec2::splat((cell - 1.0).max(1.0))), 2.0, color);
        }
    }
    p.circle_filled(rect.center(), 4.0, Color32::WHITE);
}

impl App {
    fn account_card(&mut self, ui: &mut egui::Ui) {
        let a = self.account.lock().unwrap().clone();
        card(ui, "АККАУНТ MICROSOFT", |ui| {
            ui.horizontal_wrapped(|ui| {
                if a.busy && a.signed {
                    ui.spinner();
                    ui.label(&a.step);
                } else if let Some((name, _)) = &a.profile {
                    ui.label(RichText::new(format!("✔ {name}")).size(20.0).strong().color(OK));
                    ui.label(RichText::new("лицензия: вход с проверкой Mojang").color(MUTED));
                } else if !a.error.is_empty() {
                    ui.colored_label(BAD, &a.error);
                } else {
                    ui.label(RichText::new("Не выполнен вход: будет использован ник из игры").color(MUTED));
                }
            });
            ui.horizontal(|ui| {
                if a.signed {
                    if ui.button("Выйти").clicked() {
                        account::logout(&self.account);
                    }
                } else if ui.button("Авторизовать аккаунт Microsoft").clicked() {
                    account::start(&self.account, false);
                    self.popup = true;
                    self.opened = false;
                }
            });
        });
    }

    fn login_window(&mut self, ctx: &egui::Context) {
        if !self.popup {
            return;
        }
        let a = self.account.lock().unwrap().clone();
        // Успех: окно закрывается само, ник виден в карточке.
        if a.profile.is_some() {
            self.popup = false;
            return;
        }
        egui::Window::new("Вход Microsoft").collapsible(false).resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO).show(ctx, |ui| {
                ui.set_width(360.0);
                ui.horizontal_wrapped(|ui| {
                    if a.busy {
                        ui.spinner();
                        ui.label(&a.step);
                    } else {
                        ui.colored_label(BAD, &a.error);
                    }
                });
                if !a.code.is_empty() {
                    let url = format!("https://www.microsoft.com/link?otc={}", a.code);
                    ui.vertical_centered(|ui| {
                        ui.label(RichText::new(&a.code).monospace().size(34.0).strong().color(ACCENT));
                        ui.label(RichText::new("microsoft.com/link").color(MUTED));
                    });
                    if !self.opened {
                        ctx.open_url(egui::OpenUrl::new_tab(&url));
                        self.opened = true;
                    }
                    ui.horizontal(|ui| {
                        if ui.button("Открыть страницу").clicked() {
                            ctx.open_url(egui::OpenUrl::new_tab(&url));
                        }
                        if ui.button("Копировать ссылку").clicked() {
                            ctx.copy_text(url.clone());
                        }
                    });
                }
                ui.separator();
                if ui.button(if a.busy { "Отмена" } else { "Закрыть" }).clicked() {
                    self.popup = false;
                    // Отмена незавершённого входа стирает его; вошедший без лицензии остаётся до «Выйти».
                    if a.busy {
                        account::logout(&self.account);
                    }
                }
            });
    }

    fn settings(&mut self, ui: &mut egui::Ui) {
        card(ui, "НАСТРОЙКИ", |ui| {
            egui::Grid::new("g").num_columns(2).spacing([16.0, 8.0]).show(ui, |ui| {
                // Без встроенного пароля его поле остаётся на виду.
                let all = SERVER.is_none() || self.gear;
                if all {
                    ui.label("Сервер Polarcord (ip:порт)");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.server).desired_width(300.0));
                    ui.end_row();
                }
                if all || PASSWORD.is_none() {
                    ui.label("Пароль");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.password).password(true).desired_width(300.0));
                    ui.end_row();
                }
                if all {
                    ui.label("Локальный порт");
                    ui.add(egui::DragValue::new(&mut self.cfg.local_port).range(1024..=65535));
                    ui.end_row();
                }
                ui.label("Дальность прорисовки");
                ui.add(egui::Slider::new(&mut self.cfg.view_distance, 2..=32).suffix(" чанков"));
                ui.end_row();
            });
            ui.checkbox(&mut self.cfg.action_bar, "Писать в игре над хотбаром, когда нет связи");
        });
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        let link = self.st.lock().unwrap().link.clone();
        self.sample(link.as_ref());
        {
            let a = self.account.lock().unwrap();
            let mut s = self.st.lock().unwrap();
            s.account = a.profile.clone();
            s.token = a.token.clone();
        }
        self.login_window(ctx);
        let shared = self.st.clone();
        let s = shared.lock().unwrap();
        let running = s.running;
        // Анимация только пока прокси работает.
        ctx.request_repaint_after(Duration::from_millis(if running { 50 } else { 250 }));
        let mut toggle = false;

        egui::TopBottomPanel::top("top").show(ctx, |ui| {
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                ui.label(RichText::new("Polarcord").size(22.0).strong());
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let (text, color) = if running { ("Остановить", BAD) } else { ("Запустить", ACCENT) };
                    let button = egui::Button::new(RichText::new(text).strong().color(Color32::WHITE)).fill(color).corner_radius(8);
                    if SERVER.is_none() || running {
                        toggle = ui.add(button).clicked();
                    }
                    if SERVER.is_some() && !running && ui.button(RichText::new("⚙").size(20.0)).on_hover_text("Настройки подключения").clicked() {
                        self.gear = !self.gear;
                    }
                    if running {
                        let addr = format!("127.0.0.1:{}", self.cfg.local_port);
                        if ui.button("Копировать").clicked() {
                            ui.ctx().copy_text(addr.clone());
                        }
                        ui.label(RichText::new(addr).monospace().size(16.0));
                        ui.label(RichText::new("Адрес для игры").color(MUTED));
                    }
                });
            });
            ui.add_space(6.0);
        });

        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().auto_shrink(false).show(ui, |ui| {
                if !running {
                    if SERVER.is_some() {
                        let start = egui::Button::new(RichText::new("Запустить").size(24.0).strong().color(Color32::WHITE)).fill(ACCENT).corner_radius(14);
                        toggle |= ui.add_sized([ui.available_width(), 52.0], start).clicked();
                    }
                    self.settings(ui);
                    self.account_card(ui);
                }
                let up = link.as_ref().is_some_and(|l| l.healthy());
                let mc_up = up && link.as_ref().is_some_and(|l| l.peer_mc.load(Relaxed));
                let radius = s.view.min(self.cfg.view_distance as u32) as i32;
                let expected = ((2 * radius + 1) * (2 * radius + 1)) as usize;
                let loading = s.stage == Stage::Playing
                    && s.loaded.len() < expected
                    && s.last_chunk.is_some_and(|t| t.elapsed() < Duration::from_secs(3));
                let (title, detail, color) = match (running, s.stage, &link) {
                    (false, ..) => ("Остановлено".to_string(), "Нажмите «Запустить»".to_string(), OFF),
                    (_, Stage::WaitGame, _) => ("Жду игру".into(), format!("В Minecraft: Сетевая игра, адрес 127.0.0.1:{}", self.cfg.local_port), ACCENT),
                    (_, _, None) => ("Подключаюсь к серверу".into(), s.link_note.clone(), WAIT),
                    (_, _, Some(l)) if !up => (
                        format!("Нет связи {} с", l.silence().as_secs()),
                        if l.silence().as_secs() < s.timeout {
                            format!("Игра удерживается. Через {} с сервер выведет персонажа из мира.", s.timeout - l.silence().as_secs())
                        } else {
                            "Персонаж выведен из мира. Когда связь вернётся, зайдём снова сами.".into()
                        },
                        BAD,
                    ),
                    (_, Stage::Login, _) => ("Вход на Minecraft".into(), "Связь есть, сервер входит в игру за вас".into(), WAIT),
                    (_, Stage::Loading, _) => ("Загрузка данных мира".into(), "Реестры и настройки сервера".into(), WAIT),
                    _ if loading => ("Приём чанков".into(), format!("{} из примерно {expected}. Действия и движение идут вне очереди.", s.loaded.len()), ACCENT),
                    _ => ("Играем".into(), format!("Ник: {}", s.nick), OK),
                };
                egui::Frame::new().fill(color.gamma_multiply(0.18)).stroke(Stroke::new(1.5_f32, color)).corner_radius(12).inner_margin(12).show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.label(RichText::new(title).size(24.0).strong().color(color));
                    ui.label(RichText::new(detail).size(14.0));
                    if loading {
                        ui.add(egui::ProgressBar::new(s.loaded.len() as f32 / expected as f32).fill(ACCENT).show_percentage());
                    }
                });

                let game = match s.stage {
                    Stage::WaitGame => OFF,
                    Stage::Playing => OK,
                    _ => WAIT,
                };
                let udp = match &link {
                    Some(_) if up => OK,
                    Some(_) => BAD,
                    None if s.stage != Stage::WaitGame => WAIT,
                    None => OFF,
                };
                let mc_color = if mc_up { OK } else { OFF };
                card(ui, "", |ui| {
                    chain(ui, [("Игра", game), ("Этот прокси", if running { OK } else { OFF }), ("Сервер Polarcord", udp), ("Minecraft", mc_color)],
                          [game, udp, mc_color]);
                });

                if let Some(l) = &link {
                    let ping = l.rtt_ms.load(Relaxed);
                    let saved = s.cache_bytes * 100 / (s.cache_bytes + s.net_bytes).max(1);
                    let queued = l.peer_queued.load(Relaxed) as f32 / 1024.0;
                    let (left, unit) = if queued < 1024.0 { (format!("{queued:.0}"), "КБ на сервере") } else { (format!("{:.1}", queued / 1024.0), "МБ на сервере") };
                    let metrics = [
                        ("ПИНГ", if up { ping.to_string() } else { "—".into() }, "мс", if !up { BAD } else if ping < 250 { OK } else { WAIT }),
                        ("ПРИЁМ", format!("{:.1}", self.speed.0), "КБ/с", ACCENT),
                        ("ОТДАЧА", format!("{:.1}", self.speed.1), "КБ/с", ACCENT),
                        ("ОСТАЛОСЬ", if up { left } else { "—".into() }, unit, if queued < 512.0 { OK } else { WAIT }),
                        ("СЭКОНОМЛЕНО", format!("{:.1}", s.cache_bytes as f32 / 1048576.0), "МБ", OK),
                    ];
                    // В широком окне все показатели в один ряд, в узком — в два.
                    let per_row = if ui.available_width() >= 660.0 { 5 } else { 3 };
                    for row in metrics.chunks(per_row) {
                        ui.columns(row.len(), |c| {
                            for (column, (title, value, unit, color)) in c.iter_mut().zip(row) {
                                metric(column, title, value.clone(), unit, *color);
                            }
                        });
                    }
                    card(ui, "ПИНГ ЗА 90 СЕКУНД", |ui| graph(ui, &self.pings));
                    if s.stage == Stage::Playing {
                        card(ui, "КАРТА ЧАНКОВ", |ui| {
                            ui.horizontal(|ui| {
                                chunk_map(ui, &s.loaded, radius);
                                ui.vertical(|ui| {
                                    ui.label(RichText::new(format!("{} из ~{expected}", s.loaded.len())).size(22.0).strong());
                                    ui.label(format!("Новые: {} ({:.1} МБ по сети)", s.from_net, s.net_bytes as f32 / 1048576.0));
                                    ui.label(format!("Уже были на компьютере: {}", s.from_cache));
                                    ui.label(RichText::new(format!("Экономия трафика на чанках: {saved}%")).color(MUTED));
                                });
                            });
                        });
                    }
                }
                if running {
                    self.account_card(ui);
                }
                card(ui, "ЖУРНАЛ (полный — в polarcord-client.log)", |ui| {
                    egui::ScrollArea::vertical().max_height(160.0).stick_to_bottom(true).auto_shrink(false).show(ui, |ui| {
                        for line in &s.log {
                            let bad = line.contains("Ошибка") || line.contains("Нет связи") || line.contains("отключена");
                            ui.label(RichText::new(line).monospace().size(11.5).color(if bad { BAD } else { MUTED }));
                        }
                    });
                });
            });
        });

        drop(s);
        if toggle {
            if running {
                self.stop();
            } else {
                self.start();
            }
        }
    }
}
