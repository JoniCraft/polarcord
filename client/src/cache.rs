//! Кэш кусочков чанков: один файл из записей «длина + данные».
//! В памяти лежит только указатель «хэш → место в файле», сами куски читаются с диска,
//! поэтому расход памяти почти не растёт, сколько бы карты ни пролетели.
use anyhow::{anyhow, Result};
use polarcord_common::{chunk_hash, Part, MAX_PIECES};
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Сколько данных переносится в следующий запуск (самое новое).
const CACHE_LIMIT: u64 = 32 << 20;

/// Файл больше этого — следствие старой ошибки: удаляем целиком, не разбирая.
const HUGE: u64 = 512 << 20;

/// Хэш куска → (смещение данных в файле, длина).
pub type Pieces = Arc<Mutex<HashMap<u64, (u64, u32)>>>;

pub struct Cache {
    file: File,
    end: u64,
    pub known: Pieces,
}

impl Cache {
    /// Лишнее (самое старое) отрезается только здесь, до отправки списка серверу.
    pub fn open(dir: &Path) -> Result<Cache> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("pieces.bin");
        trim(&path)?;
        let mut file = File::options().create(true).read(true).append(true).open(path)?;
        let mut known = HashMap::new();
        let mut end = 0;
        let mut r = BufReader::new(&mut file);
        let mut piece = Vec::new();
        let mut len = [0; 4];
        while r.read_exact(&mut len).is_ok() {
            piece.resize(u32::from_le_bytes(len) as usize, 0);
            r.read_exact(&mut piece)?;
            known.insert(chunk_hash(&piece), (end + 4, piece.len() as u32));
            end += 4 + piece.len() as u64;
        }
        Ok(Cache { file, end, known: Arc::new(Mutex::new(known)) })
    }

    /// Собирает пакет чанка; возвращает его и число байт (из сети, из кэша).
    pub fn build(&mut self, parts: Vec<Part>) -> Result<(Vec<u8>, u64, u64)> {
        let mut known = self.known.lock().unwrap();
        let (mut body, mut net, mut cached) = (Vec::new(), 0, 0);
        for part in parts {
            match part {
                Part::Ref(h) => {
                    let &(at, len) = known.get(&h).ok_or_else(|| anyhow!("в кэше нет куска чанка — зайдите в игру снова"))?;
                    let start = body.len();
                    body.resize(start + len as usize, 0);
                    self.file.seek(SeekFrom::Start(at))?;
                    self.file.read_exact(&mut body[start..])?;
                    cached += len as u64;
                }
                Part::New(piece) => {
                    net += piece.len() as u64;
                    body.extend_from_slice(&piece);
                    let mut record = (piece.len() as u32).to_le_bytes().to_vec();
                    record.extend_from_slice(&piece);
                    let hash = chunk_hash(&piece);
                    // Запас сверх серверного лимита: клиент обязан хранить всё, на что сервер может сослаться.
                    if known.len() < MAX_PIECES + MAX_PIECES / 4 && !known.contains_key(&hash) {
                        // В режиме append запись всегда идёт в конец, где бы ни читали до этого.
                        self.file.write_all(&record)?;
                        known.insert(hash, (self.end + 4, piece.len() as u32));
                        self.end += record.len() as u64;
                    }
                }
            }
        }
        Ok((body, net, cached))
    }
}

/// Ужимает кэши всех серверов, в том числе тех, куда игрок больше не заходит.
pub fn cleanup(root: &Path) {
    for dir in std::fs::read_dir(root).into_iter().flatten().flatten() {
        // Ошибка не мешает запуску: этот кэш проверится ещё раз при подключении.
        let _ = trim(&dir.path().join("pieces.bin"));
    }
}

/// Оставляет самые новые целые записи в пределах CACHE_LIMIT, не загружая файл в память.
fn trim(path: &Path) -> io::Result<()> {
    let Ok(mut file) = File::open(path) else { return Ok(()) };
    let size = file.metadata()?.len();
    if size > HUGE {
        drop(file);
        return std::fs::remove_file(path);
    }
    let mut records = Vec::new(); // (начало записи, длина данных)
    let mut at = 0;
    let mut len = [0; 4];
    while at + 4 <= size {
        file.seek(SeekFrom::Start(at))?;
        file.read_exact(&mut len)?;
        let n = u32::from_le_bytes(len) as u64;
        if at + 4 + n > size {
            break; // оборванная запись после сбоя
        }
        records.push((at, n));
        at += 4 + n;
    }
    let end = at;
    let mut total = 0;
    let start = records.iter().rev()
        .take_while(|r| {
            total += r.1;
            total <= CACHE_LIMIT
        })
        .last()
        .map_or(end, |r| r.0);
    if start == 0 && end == size {
        return Ok(());
    }
    let tmp = path.with_extension("tmp");
    file.seek(SeekFrom::Start(start))?;
    io::copy(&mut file.take(end - start), &mut File::create(&tmp)?)?;
    std::fs::rename(tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_back_from_disk_and_trims() {
        let dir = std::env::temp_dir().join(format!("polarcord-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut c = Cache::open(&dir).unwrap();
        let (a, b) = (vec![1u8; 700], vec![2u8; 900]);
        c.build(vec![Part::New(a.clone())]).unwrap();
        let (body, _, cached) = c.build(vec![Part::Ref(chunk_hash(&a)), Part::New(b.clone()), Part::Ref(chunk_hash(&a))]).unwrap();
        assert_eq!(body, [a.clone(), b.clone(), a.clone()].concat());
        assert_eq!(cached, 1400);
        drop(c);
        // Оборванный хвост отрезается, целые записи остаются.
        File::options().append(true).open(dir.join("pieces.bin")).unwrap().write_all(&[9, 0, 0, 0, 1]).unwrap();
        let mut c = Cache::open(&dir).unwrap();
        assert_eq!(c.build(vec![Part::Ref(chunk_hash(&b))]).unwrap().0, b);
        // Больше лимита: остаётся только новое.
        for i in 0..40u8 {
            c.build(vec![Part::New(vec![i + 10; 1 << 20])]).unwrap();
        }
        drop(c);
        let c = Cache::open(&dir).unwrap();
        assert_eq!(c.known.lock().unwrap().len(), 32);
        assert!(std::fs::metadata(dir.join("pieces.bin")).unwrap().len() <= CACHE_LIMIT + 32 * 4);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cleanup_removes_huge_cache() {
        let root = std::env::temp_dir().join(format!("polarcord-huge-{}", std::process::id()));
        std::fs::create_dir_all(root.join("server")).unwrap();
        let path = root.join("server").join("pieces.bin");
        File::create(&path).unwrap().set_len(HUGE + 1).unwrap();
        cleanup(&root);
        assert!(!path.exists());
        std::fs::remove_dir_all(root).unwrap();
    }
}
