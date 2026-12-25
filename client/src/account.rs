//! Вход Microsoft по коду (microsoft.com/link): узнаём лицензионный ник и UUID.
//! Токены остаются на этом компьютере и серверу Polarcord не передаются.
use anyhow::{anyhow, bail, Result};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SCOPE: &str = "service::user.auth.xboxlive.com::MBI_SSL";
/// Не даёт сохранению токена и выходу выполняться одновременно.
static STORE: Mutex<()> = Mutex::new(());

/// По умолчанию — ID официального лаунчера Minecraft; свой задаётся POLARCORD_MS_CLIENT_ID при сборке.
fn client_id() -> &'static str {
    option_env!("POLARCORD_MS_CLIENT_ID").unwrap_or("00000000402b5328")
}

#[derive(Default, Clone)]
pub struct Account {
    pub signed: bool,
    pub busy: bool,
    pub step: String,
    pub code: String,
    pub profile: Option<(String, [u8; 16])>,
    /// Токен Minecraft: только в памяти и только для Mojang.
    pub token: String,
    pub error: String,
    /// Растёт при отмене и выходе: старый поток видит это и прекращает работу.
    generation: u64,
}

pub type Shared = Arc<Mutex<Account>>;

/// Меняет состояние, только если вход не отменён.
fn set(a: &Shared, generation: u64, f: impl FnOnce(&mut Account)) -> Result<()> {
    let mut g = a.lock().unwrap();
    if g.generation != generation {
        bail!("отменено");
    }
    f(&mut g);
    Ok(())
}

/// Выход и отмена: забываем всё, включая сохранённый токен.
pub fn logout(a: &Shared) {
    {
        let mut g = a.lock().unwrap();
        *g = Account { generation: g.generation + 1, ..Default::default() };
    }
    let _store = STORE.lock().unwrap();
    crate::secret::delete();
}

/// `saved = true` — тихий вход по сохранённому токену, иначе новый вход по коду.
pub fn start(a: &Shared, saved: bool) {
    let generation = {
        let mut g = a.lock().unwrap();
        g.generation += 1;
        g.busy = true;
        g.signed = false;
        g.error.clear();
        g.code.clear();
        g.step = "Связываюсь с Microsoft…".into();
        g.generation
    };
    let a = a.clone();
    // Хранилище читается в фоне: оно может ждать, пока пользователь его разблокирует.
    std::thread::spawn(move || {
        let token = saved.then(crate::secret::load).flatten();
        if saved && token.is_none() {
            let _ = set(&a, generation, |g| g.busy = false);
            return;
        }
        let _ = set(&a, generation, |g| g.signed = saved);
        let result = login(&a, generation, token);
        let _ = set(&a, generation, |g| {
            g.busy = false;
            g.code.clear();
            if let Err(e) = result {
                g.error = e.to_string();
            }
        });
    });
}

/// Сохраняет токен, если за это время не нажали «Выйти».
fn remember(a: &Shared, generation: u64, token: &str) -> Result<()> {
    let _store = STORE.lock().unwrap();
    set(a, generation, |_| {})?;
    if let Err(e) = crate::secret::save(token) {
        set(a, generation, |g| g.error = format!("вход не сохранён, в следующий раз войдите снова: {e}"))?;
    }
    Ok(())
}

fn http() -> ureq::Agent {
    ureq::AgentBuilder::new().timeout(Duration::from_secs(30)).build()
}

fn form(url: &str, fields: &[(&str, &str)]) -> Result<Value> {
    match http().post(url).send_form(fields) {
        Ok(r) => Ok(r.into_json()?),
        // Отказы OAuth приходят кодом 400 с JSON внутри.
        Err(ureq::Error::Status(_, r)) => Ok(r.into_json()?),
        Err(e) => Err(anyhow!("нет связи с Microsoft: {e}")),
    }
}

fn post(url: &str, body: Value) -> Result<Value> {
    Ok(http().post(url).set("Accept", "application/json").send_json(body)
        .map_err(|e| anyhow!("ошибка входа Xbox/Minecraft: {e}"))?
        .into_json()?)
}

fn text(v: &Value, pointer: &str) -> Result<String> {
    v.pointer(pointer).and_then(Value::as_str).map(str::to_string)
        .ok_or_else(|| anyhow!("неожиданный ответ сервера (нет {pointer})"))
}

fn login(a: &Shared, generation: u64, refresh: Option<String>) -> Result<()> {
    let tokens = match refresh {
        Some(t) => form("https://login.live.com/oauth20_token.srf", &[
            ("client_id", client_id()), ("refresh_token", t.trim()), ("grant_type", "refresh_token"), ("scope", SCOPE),
        ])?,
        None => device_code(a, generation)?,
    };
    let access = text(&tokens, "/access_token").map_err(|_| anyhow!("вход устарел — нажмите «Выйти» и войдите снова"))?;
    set(a, generation, |g| {
        g.signed = true;
        g.code.clear();
        g.step = "Вход в Xbox Live…".into();
    })?;
    if let Ok(t) = text(&tokens, "/refresh_token") {
        remember(a, generation, &t)?;
    }
    let xbl = |ticket: String| post("https://user.auth.xboxlive.com/user/authenticate", json!({
        "Properties": {"AuthMethod": "RPS", "SiteName": "user.auth.xboxlive.com", "RpsTicket": ticket},
        "RelyingParty": "http://auth.xboxlive.com", "TokenType": "JWT"
    }));
    let user = xbl(format!("t={access}")).or_else(|_| xbl(access.clone()))?;
    let xsts = post("https://xsts.auth.xboxlive.com/xsts/authorize", json!({
        "Properties": {"SandboxId": "RETAIL", "UserTokens": [text(&user, "/Token")?]},
        "RelyingParty": "rp://api.minecraftservices.com/", "TokenType": "JWT"
    })).map_err(|e| anyhow!("Xbox отказал (нет профиля Xbox или детский аккаунт?): {e}"))?;
    set(a, generation, |g| g.step = "Проверяю лицензию Minecraft…".into())?;
    let identity = format!("XBL3.0 x={};{}", text(&xsts, "/DisplayClaims/xui/0/uhs")?, text(&xsts, "/Token")?);
    let mc = post("https://api.minecraftservices.com/authentication/login_with_xbox", json!({"identityToken": identity}))?;
    let token = text(&mc, "/access_token")?;
    let profile = http().get("https://api.minecraftservices.com/minecraft/profile")
        .set("Authorization", &format!("Bearer {token}")).call();
    let profile: Value = match profile {
        Ok(r) => r.into_json()?,
        Err(ureq::Error::Status(404, _)) => bail!("На этом аккаунте нет лицензии Minecraft (или ещё не создан ник)"),
        Err(e) => bail!("не удалось получить профиль: {e}"),
    };
    let name = text(&profile, "/name")?;
    let id = u128::from_str_radix(&text(&profile, "/id")?, 16)?.to_be_bytes();
    set(a, generation, |g| {
        g.profile = Some((name, id));
        g.token = token;
    })
}

/// Сообщает Mojang о входе на «сервер» с этим ID, чтобы Polarcord мог это проверить.
pub fn join(token: &str, uuid: [u8; 16], server_id: &str) -> Result<()> {
    if !server_id.starts_with("pc-") || server_id.len() != 35 {
        bail!("сервер прислал недопустимый запрос проверки");
    }
    http().post("https://sessionserver.mojang.com/session/minecraft/join")
        .send_json(json!({"accessToken": token, "selectedProfile": format!("{:032x}", u128::from_be_bytes(uuid)), "serverId": server_id}))
        .map_err(|e| anyhow!("Mojang отклонил вход: {e}"))?;
    Ok(())
}

fn device_code(a: &Shared, generation: u64) -> Result<Value> {
    let d = form("https://login.live.com/oauth20_connect.srf", &[
        ("client_id", client_id()), ("scope", SCOPE), ("response_type", "device_code"),
    ])?;
    let (device, code) = (text(&d, "/device_code")?, text(&d, "/user_code")?);
    let life = Duration::from_secs(d["expires_in"].as_u64().unwrap_or(900));
    let pause = Duration::from_secs(d["interval"].as_u64().unwrap_or(5));
    set(a, generation, |g| {
        g.code = code;
        g.step = "Ожидание авторизации в браузере…".into();
    })?;
    let started = Instant::now();
    while started.elapsed() < life {
        std::thread::sleep(pause);
        set(a, generation, |_| {})?;
        let r = form("https://login.live.com/oauth20_token.srf", &[
            ("client_id", client_id()), ("device_code", &device),
            ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
        ]);
        // Разовый обрыв связи не отменяет ожидание.
        let Ok(r) = r else { continue };
        match r["error"].as_str() {
            None => return Ok(r),
            Some("authorization_pending" | "slow_down") => {}
            Some(e) => bail!("вход отклонён: {e}"),
        }
    }
    bail!("код устарел, попробуйте ещё раз")
}
