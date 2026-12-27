# QA Ledger — plugin-redis (P6)

Clean-room: ditulis dari `pawn/redis.inc` (API native + kode error)
dan dokumentasi publik protokol RESP2 Redis. Source C++ plugin asli
tidak dibaca. Implementasi satu file: `src/lib.rs` (std saja, tanpa
dependensi baru).

Verifikasi: `cargo test -p plugin-redis -p plugin-filemanager
--offline` — **3 test redis lulus** (mock RESP server TCP lokal,
tanpa server Redis asli). Belum teruji terhadap Redis asli / di
dalam server Pawn — itu gerbang QA berikutnya.

## Native (21/21 dari redis.inc)

| Native | Signature ABI | Perilaku / return |
|---|---|---|
| Redis_Connect(host, port, auth, &client) | `sisr` | 0 + id client (>0) di reference; gagal: -2 connect/resolve, -3 AUTH ditolak, -1 port tak valid |
| Redis_Disconnect(client) | `i` | QUIT + tutup; 0 / 10 id tak valid |
| Redis_Command(client, command) | `is` | command generik, tokenisasi kutip tunggal/ganda + escape; reply dibuang; 0 / 30 reply error server / 40 I/O |
| Redis_Exists(client, key) | `is` | EXISTS, nilai integer reply |
| Redis_SetString / Redis_GetString(client, key, value, len) | `iss` / `isSi` | SET/GET; get sukses 0, key tak ada 40 + string kosong, terpotong len-1 |
| Redis_SetInt / Redis_GetInt(client, key, &value) | `isi` / `isr` | SET/GET desimal; parse gagal 60 |
| Redis_SetFloat / Redis_GetFloat(client, key, &Float:value) | `isf` / `isr` | SET/GET desimal f32; reference ditulis bit f32 |
| Redis_SetHString / Redis_SetHInt | `isss` / `issi` | HSET, 0 sukses |
| Redis_GetHString(client, key, field, value, len) | `issSi` | HGET; field tak ada 40 + kosong |
| Redis_GetHInt(client, key, field) | `iss` | nilai langsung (tanpa reference, persis .inc); field tak ada 0 |
| Redis_HExists / Redis_HDel | `iss` | nilai integer reply (0/1, jumlah terhapus) |
| Redis_HIncrBy(client, key, field, incr) | `issi` | nilai baru integer reply |
| Redis_HIncrByFloat(client, key, field, Float:incr) | `issf` | bit f32 hasil di cell (.inc tanpa tag `Float:` — script tag-cast), kode error bila gagal |
| Redis_Subscribe(host, port, auth, channel, callback, &client) | `sisssr` | connect+AUTH+SUBSCRIBE, ack divalidasi; loop async `spawn_async`, callback `callback(channel[], data[])` di main thread via `post_main_thread`; 0 + id / kode connect / 50 |
| Redis_Unsubscribe(client) | `i` | stop flag + shutdown socket (loop blocking lepas); 0 / 10 |
| Redis_Publish(client, channel, data) | `iss` | jumlah penerima integer reply |

Kode error persis .inc: -1 generic, -2 connect fail, -3 auth,
10 id tak valid, 30 reply error/tipe salah di command, 40 tak ada
reply/nil, 50 subscribe, 60 tipe reply tak sesuai. Native bernilai
mengembalikan nilai reply pada sukses dan kode error pada gagal —
tabrakan nilai vs kode (mis. HDel menghapus 10) inheren di API .inc.
Semantik return ini pilihan dari kode error .inc; belum diverifikasi
terhadap perilaku plugin asli.

## Protokol / test

| Bagian | Status | Test |
|---|---|---|
| Encode command array-of-bulk, decode +status/-error/:int/$bulk (nil)/*array bersarang (nil) | terbukti | resp_encode_decode |
| Reply rusak = 30, EOF sebelum reply = 40, batas bulk 64MiB/array/line/kedalaman | terbukti sebagian (rusak+EOF) | resp_encode_decode |
| Tokenisasi command berkutip + escape, kutip tak tertutup/kosong = 30 | terbukti | tokenize_quotes |
| Connect+AUTH (sukses -3 salah), connect gagal -2, id tak valid 10 | terbukti (mock) | mock_full_flow |
| SELECT lewat Redis_Command (tak ada parameter db di .inc; API internal `Client::select` ada) | terbukti (mock mencatat) | mock_full_flow |
| String/int/float set-get, exists, nil=40, parse int gagal=60 | terbukti (mock) | mock_full_flow |
| Command generik SET berkutip, INCR, command tak dikenal=30 | terbukti (mock) | mock_full_flow |
| Hash: HSET/HGET/HEXISTS/HDEL/HINCRBY/HINCRBYFLOAT, GetHInt field hilang=0, WRONGTYPE=30 | terbukti (mock) | mock_full_flow |
| Pub/sub: subscribe ack, publish=1 penerima, callback (channel,data), unsubscribe berhenti bersih | terbukti (mock; loop di thread test — jalur native spawn_async+forward belum diuji di host) | mock_full_flow |

## Batas

- RESP2 saja: tanpa TLS, cluster, RESP3, pipelining.
- AUTH satu argumen password; ACL username Redis 6 tidak didukung
  (bisa `Redis_Command` AUTH manual sesudah connect tanpa auth).
- Command sinkron di main thread dengan timeout connect/baca/tulis
  5 detik; hanya pub/sub yang async. Server lambat bisa menahan
  tick sampai timeout.
- Nilai string non-UTF8 dari Redis diganti lossy saat masuk Pawn.
- Satu subscription = satu channel (persis .inc); tanpa PSUBSCRIBE.
- Belum diuji: Redis asli, forward callback di host Pawn, reconnect
  otomatis (tidak ada — script connect ulang sendiri).
