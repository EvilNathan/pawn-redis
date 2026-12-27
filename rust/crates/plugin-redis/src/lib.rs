//! Plugin Redis Rust Fase 8 (P6), clean-room dari `pawn/redis.inc`
//! (API native + kode error) dan dokumentasi publik protokol RESP2
//! Redis (array of bulk strings untuk command; reply `+`/`-`/`:`/`$`/`*`).
//! Source C++ plugin asli tidak dibaca.
//!
//! Native (21, persis redis.inc): Redis_Connect, Redis_Disconnect,
//! Redis_Command, Redis_Exists, Redis_SetString, Redis_GetString,
//! Redis_SetInt, Redis_GetInt, Redis_SetFloat, Redis_GetFloat,
//! Redis_SetHString, Redis_SetHInt, Redis_GetHString, Redis_GetHInt,
//! Redis_HExists, Redis_HDel, Redis_HIncrBy, Redis_HIncrByFloat,
//! Redis_Subscribe, Redis_Unsubscribe, Redis_Publish.
//!
//! Semantik return (kode error dari redis.inc): operasi sukses yang
//! tidak mengembalikan nilai = 0; connect gagal = -1/-2/-3; id client
//! tidak valid = 10; reply error dari server = 30; tidak ada reply /
//! key tidak ada (untuk getter ber-reference) = 40; subscribe gagal
//! = 50; tipe reply tidak sesuai = 60. Native yang mengembalikan
//! nilai (Exists/HExists/HDel/HIncrBy/Publish/GetHInt) mengembalikan
//! nilai reply pada sukses dan kode error di atas pada gagal (nilai
//! bisa bertabrakan dengan kode error, itu inheren di API .inc).
//! Redis_HIncrByFloat mengembalikan bit f32 hasil di cell (native di
//! .inc tidak bertag `Float:`, script perlu tag-cast), atau kode
//! error pada gagal.
//!
//! Batas: RESP2 saja (tanpa TLS, cluster, RESP3); AUTH satu argumen
//! password (tanpa ACL username); tidak ada parameter database di
//! .inc — pakai `Redis_Command(client, "SELECT n")` (API internal
//! [`Client::select`] juga tersedia). Command sinkron dengan timeout
//! 5 detik; pub/sub berjalan async lewat `Host::spawn_async` dan
//! callback `callback(channel[], data[])` dipanggil di main thread
//! lewat `post_main_thread`.

use samp_plugin_sdk::{ForwardTarget, Host, NativeCall, Plugin, Value};
use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Kode error persis redis.inc.
pub const REDIS_ERROR_CONNECT_GENERIC: i32 = -1;
pub const REDIS_ERROR_CONNECT_FAIL: i32 = -2;
pub const REDIS_ERROR_CONNECT_AUTH: i32 = -3;
pub const REDIS_ERROR_CONTEXT_INVALID_ID: i32 = 10;
pub const REDIS_ERROR_CONTEXT_MISSING_POINTER: i32 = 20;
pub const REDIS_ERROR_COMMAND_BAD_REPLY: i32 = 30;
pub const REDIS_ERROR_COMMAND_NO_REPLY: i32 = 40;
pub const REDIS_ERROR_SUBSCRIBE_THREAD_ERROR: i32 = 50;
pub const REDIS_ERROR_UNEXPECTED_RESULT_TYPE: i32 = 60;

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BULK: usize = 64 * 1024 * 1024;
const MAX_ARRAY: usize = 1_000_000;
const MAX_LINE: usize = 64 * 1024;
const MAX_DEPTH: usize = 64;

/// Error Redis dengan kode persis redis.inc.
#[derive(Debug, Clone)]
pub struct RedisError {
    pub code: i32,
    pub message: String,
}

impl RedisError {
    fn new(code: i32, message: impl Into<String>) -> Self {
        RedisError {
            code,
            message: message.into(),
        }
    }
    fn bad_reply(message: impl Into<String>) -> Self {
        Self::new(REDIS_ERROR_COMMAND_BAD_REPLY, message)
    }
    fn no_reply(message: impl Into<String>) -> Self {
        Self::new(REDIS_ERROR_COMMAND_NO_REPLY, message)
    }
    fn unexpected(message: impl Into<String>) -> Self {
        Self::new(REDIS_ERROR_UNEXPECTED_RESULT_TYPE, message)
    }
}

impl std::fmt::Display for RedisError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "redis error {}: {}", self.code, self.message)
    }
}
impl std::error::Error for RedisError {}

/// Satu reply RESP2.
#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    Status(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
}

impl Reply {
    pub fn as_text(&self) -> Option<String> {
        match self {
            Reply::Bulk(Some(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
            Reply::Status(s) => Some(s.clone()),
            _ => None,
        }
    }
    pub fn is_nil(&self) -> bool {
        matches!(self, Reply::Bulk(None) | Reply::Array(None))
    }
}

/// Encode command RESP2: array of bulk strings.
pub fn encode_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn read_line<R: BufRead>(reader: &mut R) -> Result<Vec<u8>, RedisError> {
    let mut line = Vec::new();
    let n = reader
        .take((MAX_LINE + 2) as u64)
        .read_until(b'\n', &mut line)
        .map_err(|e| RedisError::no_reply(format!("baca reply gagal: {e}")))?;
    if n == 0 {
        return Err(RedisError::no_reply("koneksi tertutup sebelum reply"));
    }
    if !line.ends_with(b"\r\n") {
        return Err(RedisError::bad_reply(
            "baris reply tanpa CRLF / terlalu panjang",
        ));
    }
    line.truncate(line.len() - 2);
    Ok(line)
}

/// Decode satu reply RESP2 dari reader.
pub fn decode_reply<R: BufRead>(reader: &mut R) -> Result<Reply, RedisError> {
    decode_reply_depth(reader, 0)
}

fn decode_reply_depth<R: BufRead>(reader: &mut R, depth: usize) -> Result<Reply, RedisError> {
    if depth > MAX_DEPTH {
        return Err(RedisError::bad_reply("reply bersarang terlalu dalam"));
    }
    let line = read_line(reader)?;
    if line.is_empty() {
        return Err(RedisError::bad_reply("reply kosong"));
    }
    let (kind, rest) = line.split_at(1);
    let rest_str = String::from_utf8_lossy(rest).into_owned();
    match kind[0] {
        b'+' => Ok(Reply::Status(rest_str)),
        b'-' => Ok(Reply::Error(rest_str)),
        b':' => rest_str
            .trim()
            .parse::<i64>()
            .map(Reply::Integer)
            .map_err(|_| RedisError::bad_reply(format!("integer reply tidak valid: {rest_str}"))),
        b'$' => {
            let len: i64 = rest_str.trim().parse().map_err(|_| {
                RedisError::bad_reply(format!("bulk length tidak valid: {rest_str}"))
            })?;
            if len < 0 {
                return Ok(Reply::Bulk(None));
            }
            let len = len as usize;
            if len > MAX_BULK {
                return Err(RedisError::bad_reply("bulk reply melebihi batas 64MiB"));
            }
            let mut buf = vec![0u8; len + 2];
            reader
                .read_exact(&mut buf)
                .map_err(|e| RedisError::no_reply(format!("baca bulk gagal: {e}")))?;
            if &buf[len..] != b"\r\n" {
                return Err(RedisError::bad_reply("bulk reply tanpa CRLF penutup"));
            }
            buf.truncate(len);
            Ok(Reply::Bulk(Some(buf)))
        }
        b'*' => {
            let len: i64 = rest_str.trim().parse().map_err(|_| {
                RedisError::bad_reply(format!("array length tidak valid: {rest_str}"))
            })?;
            if len < 0 {
                return Ok(Reply::Array(None));
            }
            let len = len as usize;
            if len > MAX_ARRAY {
                return Err(RedisError::bad_reply("array reply melebihi batas"));
            }
            let mut items = Vec::with_capacity(len.min(1024));
            for _ in 0..len {
                items.push(decode_reply_depth(reader, depth + 1)?);
            }
            Ok(Reply::Array(Some(items)))
        }
        other => Err(RedisError::bad_reply(format!(
            "tipe reply RESP tidak dikenal: {:?}",
            other as char
        ))),
    }
}

/// Tokenisasi string command generik (`Redis_Command`): pisah spasi,
/// dukung kutip tunggal/ganda dan escape dasar di kutip ganda.
pub fn tokenize_command(command: &str) -> Result<Vec<Vec<u8>>, RedisError> {
    let bytes = command.as_bytes();
    let mut args: Vec<Vec<u8>> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let mut arg = Vec::new();
        while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
            match bytes[i] {
                b'"' | b'\'' => {
                    let quote = bytes[i];
                    i += 1;
                    let mut closed = false;
                    while i < bytes.len() {
                        let c = bytes[i];
                        if c == quote {
                            closed = true;
                            i += 1;
                            break;
                        }
                        if c == b'\\' && i + 1 < bytes.len() {
                            let next = bytes[i + 1];
                            if quote == b'"' {
                                match next {
                                    b'n' => arg.push(b'\n'),
                                    b'r' => arg.push(b'\r'),
                                    b't' => arg.push(b'\t'),
                                    b'"' | b'\\' => arg.push(next),
                                    _ => {
                                        arg.push(b'\\');
                                        arg.push(next);
                                    }
                                }
                                i += 2;
                                continue;
                            } else if next == b'\'' || next == b'\\' {
                                arg.push(next);
                                i += 2;
                                continue;
                            }
                        }
                        arg.push(c);
                        i += 1;
                    }
                    if !closed {
                        return Err(RedisError::bad_reply("kutip command tidak tertutup"));
                    }
                }
                b'\\' if i + 1 < bytes.len() => {
                    arg.push(bytes[i + 1]);
                    i += 2;
                }
                c => {
                    arg.push(c);
                    i += 1;
                }
            }
        }
        args.push(arg);
    }
    if args.is_empty() {
        return Err(RedisError::bad_reply("command kosong"));
    }
    Ok(args)
}

/// Klien Redis RESP2 sinkron di atas satu koneksi TCP.
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    /// Connect (+AUTH bila `auth` tidak kosong).
    pub fn connect(host: &str, port: i32, auth: &str) -> Result<Client, RedisError> {
        if !(1..=65535).contains(&port) {
            return Err(RedisError::new(
                REDIS_ERROR_CONNECT_GENERIC,
                format!("port tidak valid: {port}"),
            ));
        }
        let addrs: Vec<_> = (host, port as u16)
            .to_socket_addrs()
            .map_err(|e| {
                RedisError::new(
                    REDIS_ERROR_CONNECT_FAIL,
                    format!("resolve {host}:{port} gagal: {e}"),
                )
            })?
            .collect();
        if addrs.is_empty() {
            return Err(RedisError::new(
                REDIS_ERROR_CONNECT_FAIL,
                format!("resolve {host}:{port} kosong"),
            ));
        }
        let mut last_err: Option<io::Error> = None;
        let mut stream = None;
        for addr in &addrs {
            match TcpStream::connect_timeout(addr, IO_TIMEOUT) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let stream = stream.ok_or_else(|| {
            RedisError::new(
                REDIS_ERROR_CONNECT_FAIL,
                format!(
                    "connect {host}:{port} gagal: {}",
                    last_err.map(|e| e.to_string()).unwrap_or_default()
                ),
            )
        })?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
        let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
        let reader_stream = stream.try_clone().map_err(|e| {
            RedisError::new(
                REDIS_ERROR_CONNECT_GENERIC,
                format!("clone socket gagal: {e}"),
            )
        })?;
        let mut client = Client {
            reader: BufReader::new(reader_stream),
            writer: stream,
        };
        if !auth.is_empty() {
            match client.command(&[b"AUTH", auth.as_bytes()]) {
                Ok(Reply::Status(_)) => {}
                Ok(Reply::Error(msg)) => {
                    return Err(RedisError::new(
                        REDIS_ERROR_CONNECT_AUTH,
                        format!("AUTH ditolak: {msg}"),
                    ));
                }
                Ok(other) => {
                    return Err(RedisError::new(
                        REDIS_ERROR_CONNECT_AUTH,
                        format!("AUTH reply tidak terduga: {other:?}"),
                    ));
                }
                Err(e) => {
                    return Err(RedisError::new(
                        REDIS_ERROR_CONNECT_AUTH,
                        format!("AUTH gagal: {}", e.message),
                    ));
                }
            }
        }
        Ok(client)
    }

    /// Kirim command, baca satu reply. Reply error server dikembalikan
    /// sebagai `Ok(Reply::Error)`; pemanggil typed mengubahnya jadi 30.
    pub fn command(&mut self, args: &[&[u8]]) -> Result<Reply, RedisError> {
        let encoded = encode_command(args);
        self.writer
            .write_all(&encoded)
            .and_then(|_| self.writer.flush())
            .map_err(|e| RedisError::no_reply(format!("kirim command gagal: {e}")))?;
        decode_reply(&mut self.reader)
    }

    pub fn command_str(&mut self, command: &str) -> Result<Reply, RedisError> {
        let args = tokenize_command(command)?;
        let refs: Vec<&[u8]> = args.iter().map(|a| a.as_slice()).collect();
        self.command(&refs)
    }

    /// SELECT database (tidak ada native-nya di .inc; tersedia untuk
    /// pemakaian internal / lewat Redis_Command).
    pub fn select(&mut self, db: i32) -> Result<(), RedisError> {
        expect_status(self.command(&[b"SELECT", db.to_string().as_bytes()])?)
    }

    pub fn quit(&mut self) {
        let _ = self.command(&[b"QUIT"]);
        let _ = self.writer.shutdown(Shutdown::Both);
    }

    fn shutdown_handle(&self) -> io::Result<TcpStream> {
        self.writer.try_clone()
    }
}

fn expect_status(reply: Reply) -> Result<(), RedisError> {
    match reply {
        Reply::Status(_) => Ok(()),
        Reply::Error(msg) => Err(RedisError::bad_reply(msg)),
        other => Err(RedisError::unexpected(format!(
            "harap status reply, dapat {other:?}"
        ))),
    }
}

fn expect_int(reply: Reply) -> Result<i64, RedisError> {
    match reply {
        Reply::Integer(n) => Ok(n),
        Reply::Error(msg) => Err(RedisError::bad_reply(msg)),
        other => Err(RedisError::unexpected(format!(
            "harap integer reply, dapat {other:?}"
        ))),
    }
}

/// Bulk text wajib ada: nil = kode 40.
fn expect_text(reply: Reply) -> Result<String, RedisError> {
    match reply {
        Reply::Bulk(Some(bytes)) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
        Reply::Bulk(None) => Err(RedisError::no_reply("key/field tidak ada (nil)")),
        Reply::Error(msg) => Err(RedisError::bad_reply(msg)),
        other => Err(RedisError::unexpected(format!(
            "harap bulk reply, dapat {other:?}"
        ))),
    }
}

fn clamp_i32(n: i64) -> i32 {
    n.clamp(i32::MIN as i64, i32::MAX as i64) as i32
}

fn format_float(v: f32) -> String {
    format!("{v}")
}

/// Koneksi pub/sub yang sudah SUBSCRIBE ke satu channel.
pub struct PubSubConn {
    client: Client,
    pub channel: String,
}

impl PubSubConn {
    pub fn connect(
        host: &str,
        port: i32,
        auth: &str,
        channel: &str,
    ) -> Result<PubSubConn, RedisError> {
        let mut client = Client::connect(host, port, auth)?;
        let reply = client
            .command(&[b"SUBSCRIBE", channel.as_bytes()])
            .map_err(|e| {
                RedisError::new(
                    REDIS_ERROR_SUBSCRIBE_THREAD_ERROR,
                    format!("SUBSCRIBE gagal: {}", e.message),
                )
            })?;
        match &reply {
            Reply::Array(Some(items))
                if items.len() == 3 && items[0].as_text().as_deref() == Some("subscribe") => {}
            Reply::Error(msg) => {
                return Err(RedisError::new(
                    REDIS_ERROR_SUBSCRIBE_THREAD_ERROR,
                    format!("SUBSCRIBE ditolak: {msg}"),
                ));
            }
            other => {
                return Err(RedisError::new(
                    REDIS_ERROR_SUBSCRIBE_THREAD_ERROR,
                    format!("ack SUBSCRIBE tidak terduga: {other:?}"),
                ));
            }
        }
        let _ = client.writer.set_read_timeout(None);
        Ok(PubSubConn {
            client,
            channel: channel.to_owned(),
        })
    }

    pub fn shutdown_handle(&self) -> io::Result<TcpStream> {
        self.client.shutdown_handle()
    }

    /// Loop blocking: `callback(channel, data)` tiap pesan. Berhenti
    /// bersih bila `stop` diset (unsubscribe men-shutdown socket).
    pub fn run<F: FnMut(&str, &str)>(
        &mut self,
        stop: &AtomicBool,
        mut callback: F,
    ) -> Result<(), RedisError> {
        loop {
            if stop.load(Ordering::SeqCst) {
                return Ok(());
            }
            match decode_reply(&mut self.client.reader) {
                Ok(Reply::Array(Some(items))) if items.len() == 3 => {
                    if items[0].as_text().as_deref() == Some("message") {
                        let channel = items[1].as_text().unwrap_or_default();
                        let data = items[2].as_text().unwrap_or_default();
                        callback(&channel, &data);
                    }
                }
                Ok(Reply::Error(msg)) => {
                    return Err(RedisError::bad_reply(format!("pub/sub error: {msg}")));
                }
                Ok(_) => {}
                Err(e) => {
                    if stop.load(Ordering::SeqCst) {
                        return Ok(());
                    }
                    return Err(e);
                }
            }
        }
    }
}

struct SubEntry {
    stop: Arc<AtomicBool>,
    shutdown: Option<TcpStream>,
}

#[derive(Default)]
struct Inner {
    clients: HashMap<i32, Arc<Mutex<Client>>>,
    subs: HashMap<i32, SubEntry>,
    next_client_id: i32,
    next_sub_id: i32,
}

/// State plugin: registry client + subscription. I/O jaringan berjalan
/// di luar lock registry; per-client diserialkan lock client sendiri.
#[derive(Default)]
pub struct RedisState {
    inner: Mutex<Inner>,
}

impl RedisState {
    pub fn new() -> Self {
        Self::default()
    }

    fn client(&self, id: i32) -> Result<Arc<Mutex<Client>>, RedisError> {
        self.inner
            .lock()
            .unwrap()
            .clients
            .get(&id)
            .cloned()
            .ok_or_else(|| {
                RedisError::new(
                    REDIS_ERROR_CONTEXT_INVALID_ID,
                    format!("client id tidak valid: {id}"),
                )
            })
    }

    pub fn connect(&self, host: &str, port: i32, auth: &str) -> Result<i32, RedisError> {
        let client = Client::connect(host, port, auth)?;
        let mut inner = self.inner.lock().unwrap();
        inner.next_client_id += 1;
        let id = inner.next_client_id;
        inner.clients.insert(id, Arc::new(Mutex::new(client)));
        Ok(id)
    }

    pub fn disconnect(&self, id: i32) -> Result<(), RedisError> {
        let client = self
            .inner
            .lock()
            .unwrap()
            .clients
            .remove(&id)
            .ok_or_else(|| {
                RedisError::new(
                    REDIS_ERROR_CONTEXT_INVALID_ID,
                    format!("client id tidak valid: {id}"),
                )
            })?;
        client.lock().unwrap().quit();
        Ok(())
    }

    fn with_client<T>(
        &self,
        id: i32,
        f: impl FnOnce(&mut Client) -> Result<T, RedisError>,
    ) -> Result<T, RedisError> {
        let client = self.client(id)?;
        let mut guard = client.lock().unwrap();
        f(&mut guard)
    }

    pub fn command(&self, id: i32, command: &str) -> Result<Reply, RedisError> {
        self.with_client(id, |c| {
            let reply = c.command_str(command)?;
            if let Reply::Error(msg) = reply {
                return Err(RedisError::bad_reply(msg));
            }
            Ok(reply)
        })
    }

    pub fn exists(&self, id: i32, key: &str) -> Result<i64, RedisError> {
        self.with_client(id, |c| expect_int(c.command(&[b"EXISTS", key.as_bytes()])?))
    }

    pub fn set_string(&self, id: i32, key: &str, value: &str) -> Result<(), RedisError> {
        self.with_client(id, |c| {
            expect_status(c.command(&[b"SET", key.as_bytes(), value.as_bytes()])?)
        })
    }

    pub fn get_string(&self, id: i32, key: &str) -> Result<String, RedisError> {
        self.with_client(id, |c| expect_text(c.command(&[b"GET", key.as_bytes()])?))
    }

    pub fn set_int(&self, id: i32, key: &str, value: i32) -> Result<(), RedisError> {
        self.set_string(id, key, &value.to_string())
    }

    pub fn get_int(&self, id: i32, key: &str) -> Result<i32, RedisError> {
        let text = self.get_string(id, key)?;
        text.trim()
            .parse::<i64>()
            .map(clamp_i32)
            .map_err(|_| RedisError::unexpected(format!("nilai bukan integer: {text:?}")))
    }

    pub fn set_float(&self, id: i32, key: &str, value: f32) -> Result<(), RedisError> {
        self.set_string(id, key, &format_float(value))
    }

    pub fn get_float(&self, id: i32, key: &str) -> Result<f32, RedisError> {
        let text = self.get_string(id, key)?;
        text.trim()
            .parse::<f32>()
            .map_err(|_| RedisError::unexpected(format!("nilai bukan float: {text:?}")))
    }

    pub fn set_hstring(
        &self,
        id: i32,
        key: &str,
        field: &str,
        value: &str,
    ) -> Result<(), RedisError> {
        self.with_client(id, |c| {
            expect_int(c.command(&[
                b"HSET",
                key.as_bytes(),
                field.as_bytes(),
                value.as_bytes(),
            ])?)?;
            Ok(())
        })
    }

    pub fn set_hint(&self, id: i32, key: &str, field: &str, value: i32) -> Result<(), RedisError> {
        self.set_hstring(id, key, field, &value.to_string())
    }

    pub fn get_hstring(&self, id: i32, key: &str, field: &str) -> Result<String, RedisError> {
        self.with_client(id, |c| {
            expect_text(c.command(&[b"HGET", key.as_bytes(), field.as_bytes()])?)
        })
    }

    /// GetHInt mengembalikan nilai langsung; field tidak ada = 0.
    pub fn get_hint(&self, id: i32, key: &str, field: &str) -> Result<i32, RedisError> {
        match self.get_hstring(id, key, field) {
            Ok(text) => {
                text.trim().parse::<i64>().map(clamp_i32).map_err(|_| {
                    RedisError::unexpected(format!("nilai hash bukan integer: {text:?}"))
                })
            }
            Err(e) if e.code == REDIS_ERROR_COMMAND_NO_REPLY => Ok(0),
            Err(e) => Err(e),
        }
    }

    pub fn hexists(&self, id: i32, key: &str, field: &str) -> Result<i64, RedisError> {
        self.with_client(id, |c| {
            expect_int(c.command(&[b"HEXISTS", key.as_bytes(), field.as_bytes()])?)
        })
    }

    pub fn hdel(&self, id: i32, key: &str, field: &str) -> Result<i64, RedisError> {
        self.with_client(id, |c| {
            expect_int(c.command(&[b"HDEL", key.as_bytes(), field.as_bytes()])?)
        })
    }

    pub fn hincr_by(&self, id: i32, key: &str, field: &str, incr: i32) -> Result<i64, RedisError> {
        self.with_client(id, |c| {
            expect_int(c.command(&[
                b"HINCRBY",
                key.as_bytes(),
                field.as_bytes(),
                incr.to_string().as_bytes(),
            ])?)
        })
    }

    pub fn hincr_by_float(
        &self,
        id: i32,
        key: &str,
        field: &str,
        incr: f32,
    ) -> Result<f32, RedisError> {
        let text = self.with_client(id, |c| {
            expect_text(c.command(&[
                b"HINCRBYFLOAT",
                key.as_bytes(),
                field.as_bytes(),
                format_float(incr).as_bytes(),
            ])?)
        })?;
        text.trim().parse::<f32>().map_err(|_| {
            RedisError::unexpected(format!("hasil HINCRBYFLOAT bukan float: {text:?}"))
        })
    }

    pub fn publish(&self, id: i32, channel: &str, data: &str) -> Result<i64, RedisError> {
        self.with_client(id, |c| {
            expect_int(c.command(&[b"PUBLISH", channel.as_bytes(), data.as_bytes()])?)
        })
    }

    /// Buat subscription; loop dijalankan pemanggil (native:
    /// spawn_async; test: thread biasa).
    pub fn subscribe(
        &self,
        host: &str,
        port: i32,
        auth: &str,
        channel: &str,
    ) -> Result<(i32, PubSubConn, Arc<AtomicBool>), RedisError> {
        let conn = PubSubConn::connect(host, port, auth, channel)?;
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = conn.shutdown_handle().ok();
        let mut inner = self.inner.lock().unwrap();
        inner.next_sub_id += 1;
        let id = inner.next_sub_id;
        inner.subs.insert(
            id,
            SubEntry {
                stop: stop.clone(),
                shutdown,
            },
        );
        Ok((id, conn, stop))
    }

    pub fn unsubscribe(&self, id: i32) -> Result<(), RedisError> {
        let entry = self.inner.lock().unwrap().subs.remove(&id).ok_or_else(|| {
            RedisError::new(
                REDIS_ERROR_CONTEXT_INVALID_ID,
                format!("pubsub id tidak valid: {id}"),
            )
        })?;
        entry.stop.store(true, Ordering::SeqCst);
        if let Some(stream) = entry.shutdown {
            let _ = stream.shutdown(Shutdown::Both);
        }
        Ok(())
    }

    pub fn shutdown_all(&self) {
        let (clients, subs) = {
            let mut inner = self.inner.lock().unwrap();
            (
                std::mem::take(&mut inner.clients),
                std::mem::take(&mut inner.subs),
            )
        };
        for (_, entry) in subs {
            entry.stop.store(true, Ordering::SeqCst);
            if let Some(stream) = entry.shutdown {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
        for (_, client) in clients {
            client.lock().unwrap().quit();
        }
    }
}

fn truncate_for_pawn(s: &str, len: i32) -> String {
    if len <= 1 {
        return String::new();
    }
    let max = (len - 1) as usize;
    if s.len() <= max {
        return s.to_owned();
    }
    let mut end = max;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

pub struct RedisPlugin {
    state: Arc<RedisState>,
}

impl Default for RedisPlugin {
    fn default() -> Self {
        RedisPlugin {
            state: Arc::new(RedisState::new()),
        }
    }
}

fn code(r: Result<(), RedisError>) -> i32 {
    r.map(|_| 0).unwrap_or_else(|e| e.code)
}
fn value(r: Result<i64, RedisError>) -> i32 {
    r.map(clamp_i32).unwrap_or_else(|e| e.code)
}

impl Plugin for RedisPlugin {
    fn name(&self) -> &'static str {
        "plugin-redis"
    }
    fn version(&self) -> &'static str {
        "0.1.0"
    }
    fn capabilities(&self) -> u64 {
        samp_plugin_sdk::abi::CAP_ASYNC | samp_plugin_sdk::abi::CAP_FORWARD
    }

    fn on_load(&mut self, host: &Host) -> Result<(), String> {
        let st = &self.state;
        macro_rules! reg {
            ($name:literal, $sig:literal, $body:expr) => {{
                let state = st.clone();
                host.register_native($name, $sig, move |call| {
                    let state = &state;
                    $body(call, state)
                })
                .map_err(|e| format!("{} gagal daftar: {e}", $name))?;
            }};
        }

        reg!(
            "Redis_Connect",
            "sisr",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                match state.connect(&call.string(0), call.cell(1), &call.string(2)) {
                    Ok(id) => {
                        call.write_ref(3, id);
                        0
                    }
                    Err(e) => {
                        call.host().log_warn(&format!("Redis_Connect gagal: {e}"));
                        call.write_ref(3, 0);
                        e.code
                    }
                }
            }
        );
        reg!(
            "Redis_Disconnect",
            "i",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.disconnect(call.cell(0)))
            }
        );
        reg!(
            "Redis_Command",
            "is",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.command(call.cell(0), &call.string(1)).map(|_| ()))
            }
        );
        reg!(
            "Redis_Exists",
            "is",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                value(state.exists(call.cell(0), &call.string(1)))
            }
        );
        reg!(
            "Redis_SetString",
            "iss",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.set_string(call.cell(0), &call.string(1), &call.string(2)))
            }
        );
        reg!(
            "Redis_GetString",
            "isSi",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                match state.get_string(call.cell(0), &call.string(1)) {
                    Ok(v) => {
                        call.write_string(2, &truncate_for_pawn(&v, call.cell(3)));
                        0
                    }
                    Err(e) => {
                        call.write_string(2, "");
                        e.code
                    }
                }
            }
        );
        reg!(
            "Redis_SetInt",
            "isi",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.set_int(call.cell(0), &call.string(1), call.cell(2)))
            }
        );
        reg!(
            "Redis_GetInt",
            "isr",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                match state.get_int(call.cell(0), &call.string(1)) {
                    Ok(v) => {
                        call.write_ref(2, v);
                        0
                    }
                    Err(e) => e.code,
                }
            }
        );
        reg!(
            "Redis_SetFloat",
            "isf",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.set_float(call.cell(0), &call.string(1), call.float(2)))
            }
        );
        reg!(
            "Redis_GetFloat",
            "isr",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                match state.get_float(call.cell(0), &call.string(1)) {
                    Ok(v) => {
                        call.write_ref(2, v.to_bits() as i32);
                        0
                    }
                    Err(e) => e.code,
                }
            }
        );
        reg!(
            "Redis_SetHString",
            "isss",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.set_hstring(
                    call.cell(0),
                    &call.string(1),
                    &call.string(2),
                    &call.string(3),
                ))
            }
        );
        reg!(
            "Redis_SetHInt",
            "issi",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.set_hint(call.cell(0), &call.string(1), &call.string(2), call.cell(3)))
            }
        );
        reg!(
            "Redis_GetHString",
            "issSi",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                match state.get_hstring(call.cell(0), &call.string(1), &call.string(2)) {
                    Ok(v) => {
                        call.write_string(3, &truncate_for_pawn(&v, call.cell(4)));
                        0
                    }
                    Err(e) => {
                        call.write_string(3, "");
                        e.code
                    }
                }
            }
        );
        reg!(
            "Redis_GetHInt",
            "iss",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                state
                    .get_hint(call.cell(0), &call.string(1), &call.string(2))
                    .unwrap_or_else(|e| e.code)
            }
        );
        reg!(
            "Redis_HExists",
            "iss",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                value(state.hexists(call.cell(0), &call.string(1), &call.string(2)))
            }
        );
        reg!(
            "Redis_HDel",
            "iss",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                value(state.hdel(call.cell(0), &call.string(1), &call.string(2)))
            }
        );
        reg!(
            "Redis_HIncrBy",
            "issi",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                value(state.hincr_by(call.cell(0), &call.string(1), &call.string(2), call.cell(3)))
            }
        );
        reg!(
            "Redis_HIncrByFloat",
            "issf",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                match state.hincr_by_float(
                    call.cell(0),
                    &call.string(1),
                    &call.string(2),
                    call.float(3),
                ) {
                    Ok(v) => v.to_bits() as i32,
                    Err(e) => e.code,
                }
            }
        );
        reg!(
            "Redis_Subscribe",
            "sisssr",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                let host = call.host();
                let callback = call.string(4);
                if callback.is_empty() || !host.is_available() {
                    call.write_ref(5, 0);
                    return REDIS_ERROR_SUBSCRIBE_THREAD_ERROR;
                }
                match state.subscribe(
                    &call.string(0),
                    call.cell(1),
                    &call.string(2),
                    &call.string(3),
                ) {
                    Ok((id, mut conn, stop)) => {
                        host.spawn_async(move || {
                            let host_cb = host;
                            let result = conn.run(&stop, |channel, data| {
                                let host_main = host_cb;
                                let callback = callback.clone();
                                let channel = channel.to_owned();
                                let data = data.to_owned();
                                host_main.post_main_thread(move || {
                                    let _ = host_main.call_forward(
                                        ForwardTarget::All,
                                        &callback,
                                        "ss",
                                        &[Value::Str(channel), Value::Str(data)],
                                    );
                                });
                            });
                            if let Err(e) = result {
                                host.log_warn(&format!("Redis pub/sub berhenti: {e}"));
                            }
                        });
                        call.write_ref(5, id);
                        0
                    }
                    Err(e) => {
                        host.log_warn(&format!("Redis_Subscribe gagal: {e}"));
                        call.write_ref(5, 0);
                        e.code
                    }
                }
            }
        );
        reg!(
            "Redis_Unsubscribe",
            "i",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                code(state.unsubscribe(call.cell(0)))
            }
        );
        reg!(
            "Redis_Publish",
            "iss",
            |call: &mut NativeCall, state: &Arc<RedisState>| {
                value(state.publish(call.cell(0), &call.string(1), &call.string(2)))
            }
        );

        host.log_info("plugin-redis siap (21 native)");
        Ok(())
    }

    fn on_unload(&mut self) {
        self.state.shutdown_all();
    }
}

samp_plugin_sdk::export_plugin!(RedisPlugin);

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::net::TcpListener;
    use std::sync::mpsc;

    #[test]
    fn resp_encode_decode() {
        assert_eq!(
            encode_command(&[b"SET", b"k", b"v v"]),
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\nv v\r\n".to_vec()
        );
        let mut cur = Cursor::new(
            b"+OK\r\n-ERR bad\r\n:42\r\n$5\r\nhello\r\n$-1\r\n*2\r\n$1\r\na\r\n:7\r\n*-1\r\n"
                .to_vec(),
        );
        let mut reader = BufReader::new(&mut cur);
        assert_eq!(
            decode_reply(&mut reader).unwrap(),
            Reply::Status("OK".into())
        );
        assert_eq!(
            decode_reply(&mut reader).unwrap(),
            Reply::Error("ERR bad".into())
        );
        assert_eq!(decode_reply(&mut reader).unwrap(), Reply::Integer(42));
        assert_eq!(
            decode_reply(&mut reader).unwrap(),
            Reply::Bulk(Some(b"hello".to_vec()))
        );
        assert_eq!(decode_reply(&mut reader).unwrap(), Reply::Bulk(None));
        assert_eq!(
            decode_reply(&mut reader).unwrap(),
            Reply::Array(Some(vec![
                Reply::Bulk(Some(b"a".to_vec())),
                Reply::Integer(7)
            ]))
        );
        assert_eq!(decode_reply(&mut reader).unwrap(), Reply::Array(None));
        let mut bad = BufReader::new(Cursor::new(b"!x\r\n".to_vec()));
        assert_eq!(decode_reply(&mut bad).unwrap_err().code, 30);
        let mut empty = BufReader::new(Cursor::new(Vec::new()));
        assert_eq!(decode_reply(&mut empty).unwrap_err().code, 40);
    }

    #[test]
    fn tokenize_quotes() {
        let args = tokenize_command("SET greeting \"hello world\" 'it\\'s' plain\\ space").unwrap();
        assert_eq!(
            args,
            vec![
                b"SET".to_vec(),
                b"greeting".to_vec(),
                b"hello world".to_vec(),
                b"it's".to_vec(),
                b"plain space".to_vec()
            ]
        );
        assert_eq!(tokenize_command("  ").unwrap_err().code, 30);
        assert_eq!(
            tokenize_command("SET k \"unterminated").unwrap_err().code,
            30
        );
    }

    // ---- Mock RESP server (parse array-of-bulk sendiri) ----

    enum MockVal {
        Str(String),
        Hash(HashMap<String, String>),
    }

    #[derive(Default)]
    struct MockState {
        kv: HashMap<String, MockVal>,
        subs: Vec<(String, TcpStream)>,
        selected: Vec<i64>,
    }

    fn mock_read_command<R: BufRead>(reader: &mut R) -> Option<Vec<String>> {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let count: usize = line.trim().strip_prefix('*')?.parse().ok()?;
        let mut args = Vec::new();
        for _ in 0..count {
            let mut header = String::new();
            reader.read_line(&mut header).ok()?;
            let len: usize = header.trim().strip_prefix('$')?.parse().ok()?;
            let mut buf = vec![0u8; len + 2];
            reader.read_exact(&mut buf).ok()?;
            buf.truncate(len);
            args.push(String::from_utf8_lossy(&buf).into_owned());
        }
        Some(args)
    }

    fn mock_write(stream: &mut TcpStream, bytes: &[u8]) {
        let _ = stream.write_all(bytes);
        let _ = stream.flush();
    }
    fn mock_status(s: &mut TcpStream, v: &str) {
        mock_write(s, format!("+{v}\r\n").as_bytes());
    }
    fn mock_error(s: &mut TcpStream, v: &str) {
        mock_write(s, format!("-{v}\r\n").as_bytes());
    }
    fn mock_int(s: &mut TcpStream, v: i64) {
        mock_write(s, format!(":{v}\r\n").as_bytes());
    }
    fn mock_bulk(s: &mut TcpStream, v: Option<&str>) {
        match v {
            Some(v) => mock_write(s, format!("${}\r\n{v}\r\n", v.len()).as_bytes()),
            None => mock_write(s, b"$-1\r\n"),
        }
    }

    fn mock_handle(mut stream: TcpStream, state: Arc<Mutex<MockState>>) {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        while let Some(args) = mock_read_command(&mut reader) {
            if args.is_empty() {
                continue;
            }
            let cmd = args[0].to_ascii_uppercase();
            let mut st = state.lock().unwrap();
            match cmd.as_str() {
                "AUTH" => {
                    if args.get(1).map(|s| s.as_str()) == Some("secret") {
                        mock_status(&mut stream, "OK");
                    } else {
                        mock_error(&mut stream, "ERR invalid password");
                    }
                }
                "SELECT" => {
                    st.selected.push(args[1].parse().unwrap_or(-1));
                    mock_status(&mut stream, "OK");
                }
                "PING" => mock_status(&mut stream, "PONG"),
                "QUIT" => {
                    mock_status(&mut stream, "OK");
                    return;
                }
                "SET" => {
                    st.kv.insert(args[1].clone(), MockVal::Str(args[2].clone()));
                    mock_status(&mut stream, "OK");
                }
                "GET" => match st.kv.get(&args[1]) {
                    Some(MockVal::Str(v)) => {
                        let v = v.clone();
                        mock_bulk(&mut stream, Some(&v));
                    }
                    Some(MockVal::Hash(_)) => mock_error(
                        &mut stream,
                        "WRONGTYPE Operation against a key holding the wrong kind of value",
                    ),
                    None => mock_bulk(&mut stream, None),
                },
                "EXISTS" => mock_int(&mut stream, st.kv.contains_key(&args[1]) as i64),
                "DEL" => mock_int(&mut stream, st.kv.remove(&args[1]).is_some() as i64),
                "INCR" => {
                    let entry = st
                        .kv
                        .entry(args[1].clone())
                        .or_insert_with(|| MockVal::Str("0".into()));
                    match entry {
                        MockVal::Str(v) => {
                            let n: i64 = v.parse().unwrap_or(0) + 1;
                            *v = n.to_string();
                            mock_int(&mut stream, n);
                        }
                        _ => mock_error(&mut stream, "WRONGTYPE"),
                    }
                }
                "HSET" => {
                    let entry = st
                        .kv
                        .entry(args[1].clone())
                        .or_insert_with(|| MockVal::Hash(HashMap::new()));
                    match entry {
                        MockVal::Hash(h) => {
                            let is_new = h.insert(args[2].clone(), args[3].clone()).is_none();
                            mock_int(&mut stream, is_new as i64);
                        }
                        _ => mock_error(&mut stream, "WRONGTYPE"),
                    }
                }
                "HGET" => match st.kv.get(&args[1]) {
                    Some(MockVal::Hash(h)) => {
                        let v = h.get(&args[2]).cloned();
                        mock_bulk(&mut stream, v.as_deref());
                    }
                    Some(_) => mock_error(&mut stream, "WRONGTYPE"),
                    None => mock_bulk(&mut stream, None),
                },
                "HEXISTS" => {
                    let yes = matches!(st.kv.get(&args[1]), Some(MockVal::Hash(h)) if h.contains_key(&args[2]));
                    mock_int(&mut stream, yes as i64);
                }
                "HDEL" => {
                    let removed = match st.kv.get_mut(&args[1]) {
                        Some(MockVal::Hash(h)) => h.remove(&args[2]).is_some(),
                        _ => false,
                    };
                    mock_int(&mut stream, removed as i64);
                }
                "HINCRBY" => {
                    let entry = st
                        .kv
                        .entry(args[1].clone())
                        .or_insert_with(|| MockVal::Hash(HashMap::new()));
                    match entry {
                        MockVal::Hash(h) => {
                            let cur: i64 =
                                h.get(&args[2]).and_then(|v| v.parse().ok()).unwrap_or(0);
                            let n = cur + args[3].parse::<i64>().unwrap_or(0);
                            h.insert(args[2].clone(), n.to_string());
                            mock_int(&mut stream, n);
                        }
                        _ => mock_error(&mut stream, "WRONGTYPE"),
                    }
                }
                "HINCRBYFLOAT" => {
                    let entry = st
                        .kv
                        .entry(args[1].clone())
                        .or_insert_with(|| MockVal::Hash(HashMap::new()));
                    match entry {
                        MockVal::Hash(h) => {
                            let cur: f64 =
                                h.get(&args[2]).and_then(|v| v.parse().ok()).unwrap_or(0.0);
                            let n = cur + args[3].parse::<f64>().unwrap_or(0.0);
                            let text = format!("{n}");
                            h.insert(args[2].clone(), text.clone());
                            mock_bulk(&mut stream, Some(&text));
                        }
                        _ => mock_error(&mut stream, "WRONGTYPE"),
                    }
                }
                "SUBSCRIBE" => {
                    let channel = args[1].clone();
                    st.subs.push((channel.clone(), stream.try_clone().unwrap()));
                    mock_write(
                        &mut stream,
                        format!(
                            "*3\r\n$9\r\nsubscribe\r\n${}\r\n{channel}\r\n:1\r\n",
                            channel.len()
                        )
                        .as_bytes(),
                    );
                }
                "PUBLISH" => {
                    let (channel, data) = (args[1].clone(), args[2].clone());
                    let mut delivered = 0i64;
                    st.subs.retain_mut(|(ch, sub)| {
                        if *ch != channel {
                            return true;
                        }
                        let msg = format!(
                            "*3\r\n$7\r\nmessage\r\n${}\r\n{channel}\r\n${}\r\n{data}\r\n",
                            channel.len(),
                            data.len()
                        );
                        match sub.write_all(msg.as_bytes()).and_then(|_| sub.flush()) {
                            Ok(()) => {
                                delivered += 1;
                                true
                            }
                            Err(_) => false,
                        }
                    });
                    mock_int(&mut stream, delivered);
                }
                _ => mock_error(&mut stream, "ERR unknown command"),
            }
        }
    }

    fn start_mock() -> (i32, Arc<Mutex<MockState>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port() as i32;
        let state = Arc::new(Mutex::new(MockState::default()));
        let state2 = state.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(s) => {
                        let st = state2.clone();
                        std::thread::spawn(move || mock_handle(s, st));
                    }
                    Err(_) => break,
                }
            }
        });
        (port, state)
    }

    #[test]
    fn mock_full_flow() {
        let (port, mock_state) = start_mock();
        let state = RedisState::new();

        assert_eq!(
            state.connect("127.0.0.1", port, "salah").unwrap_err().code,
            REDIS_ERROR_CONNECT_AUTH
        );
        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = closed.local_addr().unwrap().port() as i32;
        drop(closed);
        assert_eq!(
            state
                .connect("127.0.0.1", closed_port, "")
                .unwrap_err()
                .code,
            REDIS_ERROR_CONNECT_FAIL
        );
        assert_eq!(state.exists(999, "k").unwrap_err().code, 10);
        assert_eq!(state.disconnect(999).unwrap_err().code, 10);
        assert_eq!(state.unsubscribe(999).unwrap_err().code, 10);

        let id = state.connect("127.0.0.1", port, "secret").unwrap();

        state.command(id, "SELECT 2").unwrap();
        assert_eq!(mock_state.lock().unwrap().selected, vec![2]);

        assert_eq!(state.exists(id, "name").unwrap(), 0);
        state.set_string(id, "name", "farhan").unwrap();
        assert_eq!(state.exists(id, "name").unwrap(), 1);
        assert_eq!(state.get_string(id, "name").unwrap(), "farhan");
        assert_eq!(state.get_string(id, "missing").unwrap_err().code, 40);
        state.set_int(id, "score", -7).unwrap();
        assert_eq!(state.get_int(id, "score").unwrap(), -7);
        state.set_float(id, "ratio", 1.5).unwrap();
        assert_eq!(state.get_float(id, "ratio").unwrap(), 1.5);
        assert_eq!(state.get_int(id, "name").unwrap_err().code, 60);

        state.command(id, "SET greeting \"hello world\"").unwrap();
        assert_eq!(state.get_string(id, "greeting").unwrap(), "hello world");
        assert_eq!(
            state.command(id, "INCR counter").unwrap(),
            Reply::Integer(1)
        );
        assert_eq!(
            state.command(id, "INCR counter").unwrap(),
            Reply::Integer(2)
        );
        assert_eq!(state.command(id, "NOSUCHCMD x").unwrap_err().code, 30);

        state.set_hstring(id, "player:1", "name", "budi").unwrap();
        state.set_hint(id, "player:1", "level", 5).unwrap();
        assert_eq!(state.get_hstring(id, "player:1", "name").unwrap(), "budi");
        assert_eq!(
            state.get_hstring(id, "player:1", "nope").unwrap_err().code,
            40
        );
        assert_eq!(state.get_hint(id, "player:1", "level").unwrap(), 5);
        assert_eq!(state.get_hint(id, "player:1", "nope").unwrap(), 0);
        assert_eq!(state.hexists(id, "player:1", "level").unwrap(), 1);
        assert_eq!(state.hexists(id, "player:1", "nope").unwrap(), 0);
        assert_eq!(state.hincr_by(id, "player:1", "level", 3).unwrap(), 8);
        assert_eq!(
            state.hincr_by_float(id, "player:1", "hp", 2.5).unwrap(),
            2.5
        );
        assert_eq!(
            state.hincr_by_float(id, "player:1", "hp", 0.25).unwrap(),
            2.75
        );
        assert_eq!(state.hdel(id, "player:1", "level").unwrap(), 1);
        assert_eq!(state.hdel(id, "player:1", "level").unwrap(), 0);
        assert_eq!(state.get_string(id, "player:1").unwrap_err().code, 30);

        let (sub_id, mut conn, stop) = state
            .subscribe("127.0.0.1", port, "secret", "chat")
            .unwrap();
        let (tx, rx) = mpsc::channel::<(String, String)>();
        let stop2 = stop.clone();
        let handle = std::thread::spawn(move || {
            conn.run(&stop2, |channel, data| {
                let _ = tx.send((channel.to_owned(), data.to_owned()));
            })
        });
        let mut receivers = 0;
        for _ in 0..50 {
            receivers = state.publish(id, "chat", "halo").unwrap();
            if receivers == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(receivers, 1);
        let (channel, data) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!((channel.as_str(), data.as_str()), ("chat", "halo"));
        state.unsubscribe(sub_id).unwrap();
        let result = handle.join().unwrap();
        assert!(result.is_ok(), "loop pub/sub berhenti bersih: {result:?}");

        state.disconnect(id).unwrap();
        assert_eq!(state.exists(id, "name").unwrap_err().code, 10);
    }
}
