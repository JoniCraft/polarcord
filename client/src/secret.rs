//! Хранение refresh-токена штатными средствами системы, без открытого текста на диске:
//! Windows — файл, зашифрованный DPAPI под учётную запись; macOS — «Связка ключей»;
//! Linux — Secret Service (GNOME Keyring, KWallet). Без хранилища токен не сохраняется.
use std::io;

/// Обращения к хранилищу идут из отдельного потока: библиотека для Linux запускает
/// свой исполнитель, что нельзя делать внутри чужого.
fn isolated<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|s| s.spawn(f).join().expect("поток хранилища"))
}

pub fn save(secret: &str) -> io::Result<()> {
    isolated(|| backend::save(secret))
}

/// `None` — токена нет или хранилище недоступно.
pub fn load() -> Option<String> {
    isolated(backend::load)
}

pub fn delete() {
    isolated(backend::delete)
}

#[cfg(windows)]
mod backend {
    use super::dpapi;
    use std::io;

    const FILE: &str = "account.txt";

    pub fn save(secret: &str) -> io::Result<()> {
        std::fs::write(FILE, dpapi::run(secret.as_bytes(), true)?)
    }

    /// Нечитаемый файл (в том числе старый, с открытым токеном) удаляется.
    pub fn load() -> Option<String> {
        let data = std::fs::read(FILE).ok()?;
        let secret = dpapi::run(&data, false).ok().and_then(|b| String::from_utf8(b).ok());
        if secret.is_none() {
            delete();
        }
        secret
    }

    pub fn delete() {
        let _ = std::fs::remove_file(FILE);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod backend {
    use keyring::Entry;
    use std::io;

    fn entry() -> keyring::Result<Entry> {
        Entry::new("polarcord", "microsoft-refresh-token")
    }

    /// Файл с открытым токеном от прошлых сборок.
    fn remove_plaintext() {
        let _ = std::fs::remove_file("account.txt");
    }

    pub fn save(secret: &str) -> io::Result<()> {
        remove_plaintext();
        entry().and_then(|e| e.set_password(secret)).map_err(io::Error::other)
    }

    pub fn load() -> Option<String> {
        remove_plaintext();
        entry().and_then(|e| e.get_password()).ok()
    }

    pub fn delete() {
        remove_plaintext();
        let _ = entry().and_then(|e| e.delete_credential());
    }
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
mod backend {
    pub fn save(_: &str) -> std::io::Result<()> {
        Err(std::io::Error::other("системное хранилище паролей не поддерживается"))
    }
    pub fn load() -> Option<String> {
        None
    }
    pub fn delete() {}
}

#[cfg(windows)]
mod dpapi {
    use std::ffi::c_void;
    use std::io;
    use std::ptr::{null, null_mut};

    #[repr(C)]
    struct Blob {
        len: u32,
        data: *mut u8,
    }

    /// Без всплывающих окон Windows.
    const UI_FORBIDDEN: u32 = 1;

    #[link(name = "crypt32")]
    extern "system" {
        fn CryptProtectData(input: *const Blob, description: *const u16, entropy: *const Blob,
            reserved: *const c_void, prompt: *const c_void, flags: u32, output: *mut Blob) -> i32;
        fn CryptUnprotectData(input: *const Blob, description: *mut *mut u16, entropy: *const Blob,
            reserved: *const c_void, prompt: *const c_void, flags: u32, output: *mut Blob) -> i32;
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn LocalFree(memory: *mut c_void) -> *mut c_void;
    }

    pub fn run(data: &[u8], encrypt: bool) -> io::Result<Vec<u8>> {
        let len = u32::try_from(data.len()).map_err(|_| io::Error::other("слишком большой секрет"))?;
        let input = Blob { len, data: data.as_ptr().cast_mut() };
        let mut output = Blob { len: 0, data: null_mut() };
        // SAFETY: input указывает на `data` и только читается; output заполняет Windows,
        // после копирования он освобождается через LocalFree, как требует DPAPI.
        unsafe {
            let ok = if encrypt {
                CryptProtectData(&input, null(), null(), null(), null(), UI_FORBIDDEN, &mut output)
            } else {
                CryptUnprotectData(&input, null_mut(), null(), null(), null(), UI_FORBIDDEN, &mut output)
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            let result = std::slice::from_raw_parts(output.data, output.len as usize).to_vec();
            LocalFree(output.data.cast());
            Ok(result)
        }
    }
}
