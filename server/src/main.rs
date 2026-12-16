use axum::{
    extract::{ConnectInfo, DefaultBodyLimit, Path, Query, State},
    http::{header, HeaderMap, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Json, Response},
    routing::{delete, get, post, put},
    Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{postgres::PgPoolOptions, FromRow, PgPool};
use std::{collections::HashMap, env, net::SocketAddr, sync::Arc};
use tokio::sync::RwLock;
use tower_http::services::ServeDir;
use uuid::Uuid;

const APP_VERSION: &str = "v118";

#[derive(Clone)]
struct SessionInfo {
    exp: i64,
    user_id: String,
    role: String,
    created_at: i64,
    device_info: String,
}

#[derive(Clone)]
struct AppState {
    pool: PgPool,
    access_key: Option<String>,
    sessions: Arc<RwLock<HashMap<String, SessionInfo>>>,
    fail_counts: Arc<RwLock<HashMap<String, (u32, i64)>>>,
    idemp_keys: Arc<RwLock<HashMap<String, (i64, i64)>>>,
}

#[derive(Deserialize)]
struct UnlockReq {
    key: String,
}

#[derive(Deserialize)]
struct PinLoginReq {
    user_id: String,
    pin: String,
}

#[derive(Deserialize)]
struct RevokeSessionsReq {
    user_id: String,
}

#[derive(Deserialize)]
struct RevokeSingleSessionReq {
    token_prefix: String,
}

#[derive(Serialize)]
struct StateRes {
    ok: bool,
    rev: i64,
    db: Option<Value>,
}

#[derive(Deserialize)]
struct SaveStateReq {
    base_rev: i64,
    force: Option<bool>,
    tx_key: Option<String>,
    db: Value,
}

#[derive(Deserialize)]
struct MediaUploadReq {
    data_url: String,
}

#[derive(Serialize)]
struct MediaUploadRes {
    ok: bool,
    id: String,
    url: String,
}

#[derive(Serialize, FromRow)]
struct User {
    id: i64,
    name: String,
    #[serde(skip_serializing)]
    #[allow(dead_code)]
    pin: String,
    role: String,
    permissions: String,
}

#[derive(Serialize, FromRow)]
struct Sku {
    code: String,
    name: String,
    default_unit: String,
    pallet_cap: i64,
}

#[derive(Serialize, FromRow)]
struct Bin {
    code: String,
    zone: String,
    rack_depth: String,
}

#[derive(Serialize, FromRow)]
struct RackStockRow {
    id: i64,
    bin_code: String,
    zone: String,
    rack_depth: String,
    sku_code: String,
    sku_name: String,
    unit: String,
    qty: i64,
    updated_at: String,
}

#[derive(Serialize, FromRow)]
struct KasirStockRow {
    sku_code: String,
    sku_name: String,
    unit: String,
    qty: i64,
    updated_at: String,
}

#[derive(Serialize, FromRow)]
struct TxLog {
    tx_id: String,
    tx_type: String,
    ref_doc: String,
    sku_code: String,
    bin_code: String,
    unit: String,
    qty: i64,
    user_name: String,
    note: String,
    created_at: String,
}

#[derive(Deserialize)]
struct LoginReq {
    pin: String,
}

#[derive(Deserialize)]
struct StockQuery {
    q: Option<String>,
}

#[derive(Deserialize)]
struct TxItem {
    sku_code: String,
    bin_code: Option<String>,
    unit: String,
    qty: i64,
}

#[derive(Deserialize)]
struct BatchTxReq {
    tx_id: String,
    tx_type: String,
    ref_doc: String,
    user_name: String,
    note: Option<String>,
    items: Vec<TxItem>,
}

#[derive(Deserialize)]
struct KasirSaleReq {
    tx_id: String,
    user_name: String,
    note: Option<String>,
    items: Vec<TxItem>,
}

#[derive(Deserialize)]
struct UpsertSkuReq {
    code: String,
    name: String,
    default_unit: String,
    pallet_cap: i64,
}

#[derive(Deserialize)]
struct UpsertBinReq {
    code: String,
    zone: String,
    rack_depth: String,
}

#[derive(Deserialize)]
struct UpsertUserReq {
    name: String,
    pin: String,
    role: String,
    permissions: String,
}

#[derive(Serialize)]
struct ApiMsg {
    ok: bool,
    message: String,
}

#[tokio::main]
async fn main() {
    let db_url = env::var("DATABASE_URL")
        .expect("DATABASE_URL wajib diisi (contoh dari Neon/Supabase PostgreSQL)");

    let access_key = env::var("WMS_ACCESS_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if access_key.is_some() {
        println!("Keamanan aktif: WMS_ACCESS_KEY terpasang");
    } else {
        println!("Peringatan: WMS_ACCESS_KEY belum diatur (mode lokal terbuka)");
    }

    let mut pool_opt = None;
    for attempt in 1..=3 {
        println!("Menghubungkan ke PostgreSQL (percobaan {}/3)...", attempt);
        match PgPoolOptions::new()
            .max_connections(5)
            .acquire_timeout(std::time::Duration::from_secs(30))
            .connect(&db_url)
            .await
        {
            Ok(p) => {
                pool_opt = Some(p);
                break;
            }
            Err(e) => {
                eprintln!("Percobaan {} gagal: {}", attempt, e);
                if attempt < 3 {
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                }
            }
        }
    }
    let pool = pool_opt.expect("Gagal koneksi ke PostgreSQL setelah 3 percobaan");

    init_db(&pool).await;

    {
        let fallback_1234 = "v2$10000$9b05fed2ad4e190dd486186c$b00cd4df9e7ba0ca7c06498246c77494702cce21adcc3bd0050feaf286a073a6";
        if let Ok(Some((rev, raw))) = sqlx::query_as::<_, (i64, String)>("SELECT rev, db_json FROM wms_state WHERE id = 1").fetch_optional(&pool).await {
            if let Ok(mut db) = serde_json::from_str::<Value>(&raw) {
                let mut fixed = 0usize;
                if let Some(users) = db.get_mut("users").and_then(|u| u.as_array_mut()) {
                    for u in users.iter_mut() {
                        if let Some(obj) = u.as_object_mut() {
                            let p = obj.get("pin").and_then(|x| x.as_str()).unwrap_or("");
                            if p.is_empty() || p == "__REDACTED__" {
                                obj.insert("pin".to_string(), Value::String(fallback_1234.to_string()));
                                fixed += 1;
                            }
                        }
                    }
                }
                if fixed > 0 {
                    if let Ok(updated) = serde_json::to_string(&db) {
                        let now = Utc::now().to_rfc3339();
                        let _ = sqlx::query("UPDATE wms_state SET rev = $1, db_json = $2, updated_at = $3 WHERE id = 1")
                            .bind(rev + 1)
                            .bind(&updated)
                            .bind(&now)
                            .execute(&pool)
                            .await;
                        println!("Auto-repair: {} PIN user yang rusak (__REDACTED__) direset ke 1234.", fixed);
                    }
                }
            }
        }
    }

    if env::args().any(|a| a == "--reset-pin") {
        let pin_hash = "v2$10000$9b05fed2ad4e190dd486186c$b00cd4df9e7ba0ca7c06498246c77494702cce21adcc3bd0050feaf286a073a6";
        let row: Option<(i64, String)> = sqlx::query_as("SELECT rev, db_json FROM wms_state WHERE id = 1")
            .fetch_optional(&pool)
            .await
            .expect("Gagal membaca wms_state");
        match row {
            Some((rev, raw)) => {
                let mut db: Value = serde_json::from_str(&raw).expect("JSON wms_state tidak valid");
                let mut cnt = 0usize;
                if let Some(users) = db.get_mut("users").and_then(|u| u.as_array_mut()) {
                    for u in users.iter_mut() {
                        if let Some(obj) = u.as_object_mut() {
                            obj.insert("pin".to_string(), Value::String(pin_hash.to_string()));
                            cnt += 1;
                        }
                    }
                }
                let updated = serde_json::to_string(&db).unwrap();
                let now = Utc::now().to_rfc3339();
                sqlx::query("UPDATE wms_state SET rev = $1, db_json = $2, updated_at = $3 WHERE id = 1")
                    .bind(rev + 1)
                    .bind(&updated)
                    .bind(&now)
                    .execute(&pool)
                    .await
                    .expect("Gagal update PIN di wms_state");
                let _ = sqlx::query("DELETE FROM wms_sessions").execute(&pool).await;
                println!("Berhasil reset PIN {} user menjadi 1234 (rev -> {}).", cnt, rev + 1);
            }
            None => {
                println!("Database wms_state masih kosong (belum ada user di server).");
            }
        }
        return;
    }

    let now_boot = Utc::now().timestamp();
    let _ = sqlx::query("DELETE FROM wms_sessions WHERE exp <= $1")
        .bind(now_boot)
        .execute(&pool)
        .await;
    let boot_sessions: Vec<(String, String, String, i64, i64, String)> =
        sqlx::query_as("SELECT token, user_id, role, exp, COALESCE(created_at, 0), COALESCE(device_info, '') FROM wms_sessions WHERE exp > $1")
            .bind(now_boot)
            .fetch_all(&pool)
            .await
            .unwrap_or_default();
    let mut init_sess_map = HashMap::new();
    for (tok, uid, role, exp, created_at, device_info) in boot_sessions {
        init_sess_map.insert(tok, SessionInfo { exp, user_id: uid, role, created_at, device_info });
    }

    let state = AppState {
        pool,
        access_key,
        sessions: Arc::new(RwLock::new(init_sess_map)),
        fail_counts: Arc::new(RwLock::new(HashMap::new())),
        idemp_keys: Arc::new(RwLock::new(HashMap::new())),
    };

    let protected_api = Router::new()
        .route("/state", get(get_wms_state).post(save_wms_state))
        .route("/auth/pin-login", post(auth_pin_login))
        .route("/auth/pin-logout", post(auth_pin_logout))
        .route("/auth/revoke-user-sessions", post(auth_revoke_user_sessions))
        .route("/auth/revoke-session", post(auth_revoke_single_session))
        .route("/auth/online-users", get(auth_online_users))
        .route("/media", post(upload_media))
        .route("/media/:id", get(get_media))
        .route("/login", post(login))
        .route("/skus", get(list_skus).post(upsert_sku))
        .route("/skus/:code", delete(delete_sku))
        .route("/bins", get(list_bins).post(upsert_bin))
        .route("/bins/:code", delete(delete_bin))
        .route("/stock", get(list_stock))
        .route("/kasir/stock", get(list_kasir_stock))
        .route("/transactions", get(list_transactions).post(create_batch_tx))
        .route("/kasir/sale", post(create_kasir_sale))
        .route("/users", get(list_users).post(create_user))
        .route("/users/:id", put(update_user).delete(delete_user))
        .route("/export/stock.csv", get(export_stock_csv))
        .route("/export/transactions.csv", get(export_transactions_csv))
        .route("/archive/prune", post(archive_prune))
        .route("/archive/list", get(archive_list))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));

    let public_api = Router::new()
        .route("/health", get(health))
        .route("/auth/unlock", post(auth_unlock))
        .route("/auth/status", get(auth_status));

    let app = Router::new()
        .nest("/api", public_api.merge(protected_api))
        .nest_service("/", ServeDir::new("static"))
        .layer(middleware::from_fn(security_headers))
        .layer(middleware::from_fn(cors_layer))
        .layer(DefaultBodyLimit::max(25 * 1024 * 1024))
        .with_state(state);

    let port = env::var("PORT").unwrap_or_else(|_| "8080".to_string());
    let addr = format!("0.0.0.0:{}", port);
    println!("FluxWMS Rust {} berjalan di http://{}", APP_VERSION, addr);

    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    .unwrap();
}

async fn cors_layer(req: Request<axum::body::Body>, next: Next) -> Response {
    let origin = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    if req.method() == axum::http::Method::OPTIONS {
        let mut res = Response::new(axum::body::Body::empty());
        *res.status_mut() = StatusCode::NO_CONTENT;
        if let Some(orig) = origin {
            let h = res.headers_mut();
            if let Ok(v) = orig.parse() { h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, v); }
            h.insert(header::ACCESS_CONTROL_ALLOW_CREDENTIALS, "true".parse().unwrap());
            h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, "GET, POST, PUT, DELETE, OPTIONS".parse().unwrap());
            h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, "Content-Type, Authorization, X-Flux-Session".parse().unwrap());
            h.insert(header::VARY, "Origin".parse().unwrap());
        }
        return res;
    }
    let mut res = next.run(req).await;
    if let Some(orig) = origin {
        let h = res.headers_mut();
        if let Ok(v) = orig.parse() { h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, v); }
        h.insert(header::ACCESS_CONTROL_ALLOW_CREDENTIALS, "true".parse().unwrap());
        h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, "GET, POST, PUT, DELETE, OPTIONS".parse().unwrap());
        h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, "Content-Type, Authorization, X-Flux-Session".parse().unwrap());
        h.insert(header::VARY, "Origin".parse().unwrap());
    }
    res
}

async fn security_headers(req: Request<axum::body::Body>, next: Next) -> Response {
    let p = req.uri().path().to_string();
    let is_html = p == "/" || p.ends_with(".html");
    let mut res = next.run(req).await;
    if is_html {
        res.headers_mut().insert(
            header::CACHE_CONTROL,
            "no-store, no-cache, must-revalidate".parse().unwrap(),
        );
    }
    let h = res.headers_mut();
    h.insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
    h.insert(header::X_FRAME_OPTIONS, "DENY".parse().unwrap());
    h.insert(header::REFERRER_POLICY, "no-referrer".parse().unwrap());
    h.insert(
        header::HeaderName::from_static("permissions-policy"),
        "camera=(self), microphone=(), geolocation=()".parse().unwrap(),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        "default-src 'self'; script-src 'self' 'unsafe-inline' https://cdn.tailwindcss.com https://cdn.jsdelivr.net; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; img-src 'self' data: blob:; font-src 'self' data: https://fonts.gstatic.com; connect-src 'self' https: http:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'; form-action 'self'".parse().unwrap(),
    );
    res
}

fn const_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn sha256_bytes(msg: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
        0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
        0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
        0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
    ];
    let mut padded = msg.to_vec();
    let bit_len = (msg.len() as u64) * 8;
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[i * 4], chunk[i * 4 + 1], chunk[i * 4 + 2], chunk[i * 4 + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g; g = f; f = e; e = d.wrapping_add(t1);
            d = c; c = b; b = a; a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a); h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c); h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e); h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g); h[7] = h[7].wrapping_add(hh);
    }
    let mut out = [0u8; 32];
    for i in 0..8 {
        out[i * 4..i * 4 + 4].copy_from_slice(&h[i].to_be_bytes());
    }
    out
}

fn verify_pin_v2(pin: &str, stored: &str) -> bool {
    let parts: Vec<&str> = stored.split('$').collect();
    if parts.len() != 4 || parts[0] != "v2" {
        return false;
    }
    let Ok(iter) = parts[1].parse::<usize>() else { return false };
    if iter == 0 || iter > 200_000 || parts[2].len() != 24 || parts[3].len() != 64 {
        return false;
    }
    let mut salt = Vec::with_capacity(12);
    for i in (0..parts[2].len()).step_by(2) {
        let Ok(b) = u8::from_str_radix(&parts[2][i..i + 2], 16) else { return false };
        salt.push(b);
    }
    let enc = format!("flux2:{}", pin);
    let mut buf = Vec::with_capacity(32 + salt.len() + enc.len());
    buf.extend_from_slice(&salt);
    buf.extend_from_slice(enc.as_bytes());
    let mut h = sha256_bytes(&buf);
    for _ in 1..iter {
        buf.clear();
        buf.extend_from_slice(&h);
        buf.extend_from_slice(&salt);
        buf.extend_from_slice(enc.as_bytes());
        h = sha256_bytes(&buf);
    }
    let mut hex_out = String::with_capacity(64);
    for b in h {
        hex_out.push_str(&format!("{:02x}", b));
    }
    const_eq(hex_out.as_bytes(), parts[3].as_bytes())
}

fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim() == name {
                return Some(v.trim().to_string());
            }
        }
    }
    None
}

fn extract_session_token(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers.get("x-flux-session").and_then(|x| x.to_str().ok()) {
        let t = v.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    if let Some(v) = headers.get(header::AUTHORIZATION).and_then(|x| x.to_str().ok()) {
        if let Some(t) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
            let trimmed = t.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    extract_cookie(headers, "wms_session")
}

fn is_https_req(headers: &HeaderMap) -> bool {
    if let Some(proto) = headers.get("x-forwarded-proto").and_then(|v| v.to_str().ok()) {
        if proto.trim().eq_ignore_ascii_case("https") {
            return true;
        }
    }
    if let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
        if origin.starts_with("https://") {
            return true;
        }
    }
    false
}

fn client_rate_key(prefix: &str, headers: &HeaderMap, addr: SocketAddr) -> String {
    let peer = addr.ip();
    // Only trust forwarded IP headers when request comes through local reverse proxy (e.g. cloudflared)
    let ip_str = if peer.is_loopback() {
        headers
            .get("cf-connecting-ip")
            .or_else(|| headers.get("x-forwarded-for"))
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| peer.to_string())
    } else {
        peer.to_string()
    };
    format!("{}:{}", prefix, ip_str)
}

async fn check_rate_limit(state: &AppState, key: &str, now: i64) -> Option<i64> {
    let fails = state.fail_counts.read().await;
    if let Some(&(cnt, until)) = fails.get(key) {
        if cnt >= 5 && now < until {
            return Some(until - now);
        }
    }
    None
}

async fn record_auth_failure(state: &AppState, key: String, now: i64) {
    let mut fails = state.fail_counts.write().await;
    if fails.len() > 2000 {
        fails.retain(|_, &mut (_, until)| until > now);
    }
    let entry = fails.entry(key).or_insert((0, 0));
    if entry.1 > 0 && now >= entry.1 {
        entry.0 = 0;
        entry.1 = 0;
    }
    entry.0 += 1;
    if entry.0 >= 5 {
        entry.1 = now + 60;
    }
}

async fn clear_auth_failure(state: &AppState, key: &str) {
    let mut fails = state.fail_counts.write().await;
    fails.remove(key);
}

fn is_admin_role(role: &str) -> bool {
    role.trim().eq_ignore_ascii_case("admin")
}

fn extract_device_info(headers: &HeaderMap) -> String {
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_lowercase();
    if ua.contains("fluxwms") || ua.contains("capacitor") || ua.contains("; wv)") {
        if ua.contains("android") { return "Android APK".to_string(); }
        return "Mobile APK".to_string();
    }
    if ua.contains("android") { return "Android Browser".to_string(); }
    if ua.contains("iphone") || ua.contains("ipad") { return "iPhone/iPad".to_string(); }
    if ua.contains("windows") { return "Windows PC".to_string(); }
    if ua.contains("macintosh") || ua.contains("mac os") { return "Mac".to_string(); }
    if ua.contains("linux") { return "Linux".to_string(); }
    "Perangkat".to_string()
}

fn req_is_admin(req_ext: &Option<SessionInfo>) -> bool {
    req_ext
        .as_ref()
        .map(|s| is_admin_role(&s.role))
        .unwrap_or(false)
}

fn req_is_authenticated_user(state: &AppState, req_ext: &Option<SessionInfo>) -> bool {
    if state.access_key.is_none() {
        return true;
    }
    req_ext
        .as_ref()
        .map(|s| !s.user_id.is_empty() && s.role != "GUEST")
        .unwrap_or(false)
}

fn redact_users_pins(db: &mut Value) {
    if let Some(users) = db.get_mut("users").and_then(|u| u.as_array_mut()) {
        for u in users {
            if let Some(obj) = u.as_object_mut() {
                obj.insert("pin".to_string(), Value::String("__REDACTED__".to_string()));
            }
        }
    }
}

fn users_metadata_equal(a: Option<&Value>, b: Option<&Value>) -> bool {
    let (Some(ua), Some(ub)) = (a.and_then(|x| x.as_array()), b.and_then(|x| x.as_array())) else {
        return a == b;
    };
    if ua.len() != ub.len() {
        return false;
    }
    for (x, y) in ua.iter().zip(ub.iter()) {
        if x.get("id") != y.get("id")
            || x.get("name") != y.get("name")
            || x.get("role") != y.get("role")
            || x.get("perms") != y.get("perms")
            || x.get("permissions") != y.get("permissions")
            || x.get("mods") != y.get("mods")
            || x.get("maxDevices") != y.get("maxDevices")
        {
            return false;
        }
    }
    true
}

async fn require_auth(
    State(state): State<AppState>,
    mut req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let now = Utc::now().timestamp();
    if let Some(tok) = extract_session_token(req.headers()) {
        let sessions = state.sessions.read().await;
        if let Some(info) = sessions.get(&tok) {
            if info.exp > now {
                let cloned = info.clone();
                drop(sessions);
                req.extensions_mut().insert(Some(cloned));
                return next.run(req).await;
            }
        }
    }
    if state.access_key.is_none() {
        req.extensions_mut().insert(None::<SessionInfo>);
        return next.run(req).await;
    }
    (
        StatusCode::UNAUTHORIZED,
        Json(ApiMsg {
            ok: false,
            message: "Diperlukan kunci akses server".to_string(),
        }),
    )
        .into_response()
}

async fn auth_status(State(state): State<AppState>, headers: HeaderMap) -> Json<Value> {
    if state.access_key.is_none() {
        return Json(serde_json::json!({ "ok": true, "locked": false, "version": APP_VERSION }));
    }
    let now = Utc::now().timestamp();
    let (unlocked, pin_auth) = if let Some(tok) = extract_session_token(&headers) {
        let sessions = state.sessions.read().await;
        sessions.get(&tok).filter(|i| i.exp > now).map(|i| (true, !i.user_id.is_empty())).unwrap_or((false, false))
    } else {
        (false, false)
    };
    Json(serde_json::json!({ "ok": true, "locked": !unlocked, "pin_auth": pin_auth, "version": APP_VERSION }))
}

async fn auth_unlock(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<UnlockReq>,
) -> impl IntoResponse {
    let Some(ref expected) = state.access_key else {
        return (
            StatusCode::OK,
            Json(ApiMsg {
                ok: true,
                message: "Server tidak dikunci".to_string(),
            }),
        )
            .into_response();
    };
    let now = Utc::now().timestamp();
    let client_key = client_rate_key("unlock", &headers, addr);

    if let Some(wait) = check_rate_limit(&state, &client_key, now).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(ApiMsg {
                ok: false,
                message: format!("Terlalu banyak percobaan. Tunggu {} detik", wait),
            }),
        )
            .into_response();
    }

    if !const_eq(req.key.trim().as_bytes(), expected.as_bytes()) {
        record_auth_failure(&state, client_key, now).await;
        return (
            StatusCode::UNAUTHORIZED,
            Json(ApiMsg {
                ok: false,
                message: "Kunci akses server salah".to_string(),
            }),
        )
            .into_response();
    }

    clear_auth_failure(&state, &client_key).await;

    let token = Uuid::new_v4().simple().to_string();
    let exp = now + 86400 * 7;
    {
        let mut sessions = state.sessions.write().await;
        sessions.retain(|_, v| v.exp > now);
        if sessions.len() > 2000 {
            sessions.clear();
        }
        sessions.insert(
            token.clone(),
            SessionInfo {
                exp,
                user_id: String::new(),
                role: "GUEST".to_string(),
                created_at: now,
                device_info: extract_device_info(&headers),
            },
        );
    }
    let _ = sqlx::query("INSERT INTO wms_sessions (token, user_id, role, exp) VALUES ($1, '', 'GUEST', $2) ON CONFLICT (token) DO UPDATE SET user_id='', role='GUEST', exp=$2")
        .bind(&token)
        .bind(exp)
        .execute(&state.pool)
        .await;

    let secure_attr = if is_https_req(&headers) { "; Secure" } else { "" };
    let mut resp_headers = HeaderMap::new();
    let cookie = format!(
        "wms_session={}; Path=/; HttpOnly; SameSite=Strict{}; Max-Age={}",
        token,
        secure_attr,
        86400 * 7
    );
    resp_headers.insert(header::SET_COOKIE, cookie.parse().unwrap());
    (
        StatusCode::OK,
        resp_headers,
        Json(serde_json::json!({
            "ok": true,
            "message": "Akses server terbuka",
            "token": token
        })),
    )
        .into_response()
}

async fn auth_pin_login(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<PinLoginReq>,
) -> impl IntoResponse {
    let now = Utc::now().timestamp();
    let client_key = client_rate_key("pin", &headers, addr);

    if let Some(wait) = check_rate_limit(&state, &client_key, now).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(ApiMsg {
                ok: false,
                message: format!("Terlalu banyak percobaan PIN. Tunggu {} detik", wait),
            }),
        )
            .into_response();
    }

    let row: Option<(String,)> = sqlx::query_as("SELECT db_json FROM wms_state WHERE id = 1")
        .fetch_optional(&state.pool)
        .await
        .unwrap_or(None);

    let mut verified_role = None;
    let mut resolved_user_id = req.user_id.trim().to_string();
    let mut effective_limit: usize = 1;
    let mut limit_mode = String::from("kick");
    if let Some((raw,)) = row {
        if let Ok(db) = serde_json::from_str::<Value>(&raw) {
            let global_lim = db.get("maxDevicesPerUser").and_then(|x| x.as_i64()).unwrap_or(1);
            if let Some(m) = db.get("sessionLimitMode").and_then(|x| x.as_str()) {
                if m == "reject" || m == "kick" {
                    limit_mode = m.to_string();
                }
            }
            if let Some(users) = db.get("users").and_then(|u| u.as_array()) {
                for u in users {
                    let uid = u.get("id").and_then(|x| x.as_str().map(|s| s.to_string()).or_else(|| x.as_i64().map(|n| n.to_string()))).unwrap_or_default();
                    let uname = u.get("name").and_then(|x| x.as_str()).unwrap_or("");
                    let typed_id = req.user_id.trim();
                    if uid.eq_ignore_ascii_case(typed_id) || (!uname.is_empty() && uname.eq_ignore_ascii_case(typed_id)) {
                        let stored_pin = u.get("pin").and_then(|x| x.as_str()).unwrap_or("");
                        let role = u.get("role").and_then(|x| x.as_str()).unwrap_or("Operator");
                        let u_lim = u.get("maxDevices").and_then(|x| x.as_i64()).unwrap_or(0);
                        effective_limit = if role == "Admin" {
                            1
                        } else if u_lim < 0 {
                            0
                        } else if u_lim > 0 {
                            u_lim as usize
                        } else if global_lim <= 0 {
                            0
                        } else {
                            global_lim as usize
                        };
                        let pin_owned = req.pin.trim().to_string();
                        let stored_owned = stored_pin.to_string();
                        let ok = tokio::task::spawn_blocking(move || verify_pin_v2(&pin_owned, &stored_owned))
                            .await
                            .unwrap_or(false);
                        if ok {
                            verified_role = Some(role.to_string());
                            resolved_user_id = uid.clone();
                        }
                        break;
                    }
                }
            }
        }
    }

    let Some(role) = verified_role else {
        record_auth_failure(&state, client_key, now).await;
        return (
            StatusCode::UNAUTHORIZED,
            Json(ApiMsg {
                ok: false,
                message: "Verifikasi PIN server gagal".to_string(),
            }),
        )
            .into_response();
    };

    clear_auth_failure(&state, &client_key).await;

    // Rotate session token on privilege change to prevent session fixation
    let new_tok = Uuid::new_v4().simple().to_string();
    let old_tok_opt = extract_session_token(&headers);
    let mut kicked_tokens: Vec<String> = Vec::new();
    {
        let mut sessions = state.sessions.write().await;
        if let Some(ref old_tok) = old_tok_opt {
            sessions.remove(old_tok);
        }
        sessions.retain(|_, v| v.exp > now);
        if effective_limit > 0 {
            let mut active: Vec<(String, i64)> = sessions
                .iter()
                .filter(|(_, v)| v.user_id == resolved_user_id)
                .map(|(k, v)| (k.clone(), v.exp))
                .collect();
            if active.len() >= effective_limit {
                if limit_mode == "reject" {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(ApiMsg {
                            ok: false,
                            message: format!(
                                "Batas perangkat tercapai: akun ini sedang login di {} perangkat (maks {}). Logout perangkat lain dulu atau hubungi Admin.",
                                active.len(),
                                effective_limit
                            ),
                        }),
                    )
                        .into_response();
                } else {
                    active.sort_by_key(|x| x.1);
                    let to_kick = active.len() - effective_limit + 1;
                    for (ktok, _) in active.into_iter().take(to_kick) {
                        sessions.remove(&ktok);
                        kicked_tokens.push(ktok);
                    }
                }
            }
        }
        if sessions.len() > 2000 {
            sessions.clear();
        }
        let dev_info = extract_device_info(&headers);
        sessions.insert(
            new_tok.clone(),
            SessionInfo {
                exp: now + 86400 * 7,
                user_id: resolved_user_id.clone(),
                role: role.clone(),
                created_at: now,
                device_info: dev_info.clone(),
            },
        );
    }
    if let Some(ref old_tok) = old_tok_opt {
        let _ = sqlx::query("DELETE FROM wms_sessions WHERE token = $1").bind(old_tok).execute(&state.pool).await;
    }
    for ktok in kicked_tokens {
        let _ = sqlx::query("DELETE FROM wms_sessions WHERE token = $1").bind(&ktok).execute(&state.pool).await;
    }
    let dev_info_db = extract_device_info(&headers);
    let _ = sqlx::query("INSERT INTO wms_sessions (token, user_id, role, exp, created_at, device_info) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (token) DO UPDATE SET user_id=$2, role=$3, exp=$4, created_at=$5, device_info=$6")
        .bind(&new_tok)
        .bind(&resolved_user_id)
        .bind(&role)
        .bind(now + 86400 * 7)
        .bind(now)
        .bind(&dev_info_db)
        .execute(&state.pool)
        .await;

    let secure_attr = if is_https_req(&headers) { "; Secure" } else { "" };
    let mut resp_headers = HeaderMap::new();
    let cookie = format!(
        "wms_session={}; Path=/; HttpOnly; SameSite=Strict{}; Max-Age={}",
        new_tok,
        secure_attr,
        86400 * 7
    );
    resp_headers.insert(header::SET_COOKIE, cookie.parse().unwrap());
    (
        StatusCode::OK,
        resp_headers,
        Json(serde_json::json!({
            "ok": true,
            "message": format!("Sesi {} terverifikasi", role),
            "token": new_tok,
            "user_id": resolved_user_id,
            "role": role
        })),
    )
        .into_response()
}

async fn auth_pin_logout(State(state): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    let now = Utc::now().timestamp();
    let new_tok = Uuid::new_v4().simple().to_string();
    {
        let mut sessions = state.sessions.write().await;
        if let Some(old_tok) = extract_session_token(&headers) {
            sessions.remove(&old_tok);
        }
        if state.access_key.is_some() {
            sessions.insert(
                new_tok.clone(),
                SessionInfo {
                    exp: now + 86400 * 7,
                    user_id: String::new(),
                    role: "GUEST".to_string(),
                    created_at: now,
                    device_info: extract_device_info(&headers),
                },
            );
        }
    }

    let secure_attr = if is_https_req(&headers) { "; Secure" } else { "" };
    let mut resp_headers = HeaderMap::new();
    if state.access_key.is_some() {
        let cookie = format!(
            "wms_session={}; Path=/; HttpOnly; SameSite=Strict{}; Max-Age={}",
            new_tok,
            secure_attr,
            86400 * 7
        );
        resp_headers.insert(header::SET_COOKIE, cookie.parse().unwrap());
    } else {
        let cookie = format!(
            "wms_session=; Path=/; HttpOnly; SameSite=Strict{}; Max-Age=0",
            secure_attr
        );
        resp_headers.insert(header::SET_COOKIE, cookie.parse().unwrap());
    }
    (
        StatusCode::OK,
        resp_headers,
        Json(serde_json::json!({
            "ok": true,
            "message": "Sesi PIN ditutup",
            "token": if state.access_key.is_some() { Some(&new_tok) } else { None }
        })),
    )
}

async fn auth_revoke_user_sessions(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(req): Json<RevokeSessionsReq>,
) -> impl IntoResponse {
    if !req_is_admin(&req_ext.0) {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh memutus sesi perangkat user".to_string(),
            }),
        )
            .into_response();
    }
    let target = req.user_id.trim().to_string();
    if target.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "user_id wajib diisi".to_string(),
            }),
        )
            .into_response();
    }
    let mut removed = 0usize;
    {
        let mut sessions = state.sessions.write().await;
        let to_del: Vec<String> = sessions
            .iter()
            .filter(|(_, v)| v.user_id == target)
            .map(|(k, _)| k.clone())
            .collect();
        removed = to_del.len();
        for k in to_del {
            sessions.remove(&k);
        }
    }
    let _ = sqlx::query("DELETE FROM wms_sessions WHERE user_id = $1")
        .bind(&target)
        .execute(&state.pool)
        .await;
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "ok": true,
            "removed": removed,
            "message": format!("{} sesi perangkat untuk {} diputus", removed, target)
        })),
    )
        .into_response()
}

async fn auth_revoke_single_session(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(req): Json<RevokeSingleSessionReq>,
) -> impl IntoResponse {
    if !req_is_admin(&req_ext.0) {
        return (
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh memutus sesi perangkat".to_string(),
            }),
        )
            .into_response();
    }
    let pfx = req.token_prefix.trim();
    if pfx.len() < 8 {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Token prefix tidak valid".to_string(),
            }),
        )
            .into_response();
    }
    let mut target_tok: Option<String> = None;
    {
        let mut sessions = state.sessions.write().await;
        if let Some(k) = sessions.keys().find(|k| k.starts_with(pfx)).cloned() {
            sessions.remove(&k);
            target_tok = Some(k);
        }
    }
    if let Some(tok) = target_tok {
        let _ = sqlx::query("DELETE FROM wms_sessions WHERE token = $1")
            .bind(&tok)
            .execute(&state.pool)
            .await;
        return (
            StatusCode::OK,
            Json(serde_json::json!({ "ok": true, "message": "Sesi perangkat diputus" })),
        )
            .into_response();
    }
    (
        StatusCode::NOT_FOUND,
        Json(ApiMsg {
            ok: false,
            message: "Sesi sudah tidak aktif".to_string(),
        }),
    )
        .into_response()
}

async fn auth_online_users(
    State(state): State<AppState>,
    headers: HeaderMap,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
) -> impl IntoResponse {
    if !req_is_authenticated_user(&state, &req_ext.0) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ApiMsg {
                ok: false,
                message: "Login PIN user diperlukan".to_string(),
            }),
        )
            .into_response();
    }
    let now = Utc::now().timestamp();
    let cur_tok = extract_session_token(&headers).unwrap_or_default();
    let is_admin = req_is_admin(&req_ext.0);

    let row: Option<(String,)> = sqlx::query_as("SELECT db_json FROM wms_state WHERE id = 1")
        .fetch_optional(&state.pool)
        .await
        .unwrap_or(None);

    let mut global_lim: i64 = 1;
    let mut user_list: Vec<(String, String, String, i64)> = Vec::new();
    if let Some((raw,)) = row {
        if let Ok(db) = serde_json::from_str::<Value>(&raw) {
            global_lim = db.get("maxDevicesPerUser").and_then(|x| x.as_i64()).unwrap_or(1);
            if let Some(users) = db.get("users").and_then(|u| u.as_array()) {
                for u in users {
                    let uid = u.get("id").and_then(|x| x.as_str().map(|s| s.to_string()).or_else(|| x.as_i64().map(|n| n.to_string()))).unwrap_or_default();
                    let name = u.get("name").and_then(|x| x.as_str()).unwrap_or(&uid).to_string();
                    let role = u.get("role").and_then(|x| x.as_str()).unwrap_or("Operator").to_string();
                    let u_lim = u.get("maxDevices").and_then(|x| x.as_i64()).unwrap_or(0);
                    let eff = if role == "Admin" {
                        1
                    } else if u_lim < 0 {
                        0
                    } else if u_lim > 0 {
                        u_lim
                    } else if global_lim <= 0 {
                        0
                    } else {
                        global_lim
                    };
                    if !uid.is_empty() {
                        user_list.push((uid, name, role, eff));
                    }
                }
            }
        }
    }

    let sessions = state.sessions.read().await;
    let mut total_online_sessions = 0usize;
    let mut out_users: Vec<Value> = Vec::new();

    for (uid, name, role, eff) in user_list {
        let mut active: Vec<Value> = sessions
            .iter()
            .filter(|(_, v)| v.exp > now && v.user_id == uid)
            .map(|(tok, v)| {
                let is_self = !cur_tok.is_empty() && tok == &cur_tok;
                let pfx: String = tok.chars().take(10).collect();
                serde_json::json!({
                    "token_prefix": if is_admin { pfx } else { String::new() },
                    "device": if v.device_info.is_empty() { "Perangkat" } else { &v.device_info },
                    "login_at": v.created_at,
                    "expires_at": v.exp,
                    "is_current": is_self
                })
            })
            .collect();
        active.sort_by_key(|x| std::cmp::Reverse(x.get("login_at").and_then(|v| v.as_i64()).unwrap_or(0)));
        total_online_sessions += active.len();
        out_users.push(serde_json::json!({
            "user_id": uid,
            "name": name,
            "role": role,
            "max_devices": eff,
            "online_count": active.len(),
            "sessions": active
        }));
    }

    out_users.sort_by(|a, b| {
        let ca = a.get("online_count").and_then(|v| v.as_u64()).unwrap_or(0);
        let cb = b.get("online_count").and_then(|v| v.as_u64()).unwrap_or(0);
        cb.cmp(&ca)
    });

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "ok": true,
            "total_sessions": total_online_sessions,
            "users": out_users
        })),
    )
        .into_response()
}

async fn init_db(pool: &PgPool) {
    let schema = r#"
        CREATE TABLE IF NOT EXISTS wms_state (
            id INTEGER PRIMARY KEY,
            rev BIGINT NOT NULL DEFAULT 0,
            db_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS wms_sessions (
            token TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            role TEXT NOT NULL,
            exp BIGINT NOT NULL
        );
        ALTER TABLE wms_sessions ADD COLUMN IF NOT EXISTS created_at BIGINT NOT NULL DEFAULT 0;
        ALTER TABLE wms_sessions ADD COLUMN IF NOT EXISTS device_info TEXT NOT NULL DEFAULT '';
        CREATE TABLE IF NOT EXISTS wms_media (
            id TEXT PRIMARY KEY,
            mime TEXT NOT NULL,
            data_base64 TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS users (
            id BIGSERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            pin TEXT NOT NULL UNIQUE,
            role TEXT NOT NULL,
            permissions TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS skus (
            code TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            default_unit TEXT NOT NULL,
            pallet_cap BIGINT NOT NULL DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS bins (
            code TEXT PRIMARY KEY,
            zone TEXT NOT NULL,
            rack_depth TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS rack_stock (
            id BIGSERIAL PRIMARY KEY,
            bin_code TEXT NOT NULL,
            sku_code TEXT NOT NULL,
            unit TEXT NOT NULL,
            qty BIGINT NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL,
            UNIQUE(bin_code, sku_code, unit)
        );
        CREATE TABLE IF NOT EXISTS kasir_stock (
            sku_code TEXT PRIMARY KEY,
            unit TEXT NOT NULL,
            qty BIGINT NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS transactions (
            id BIGSERIAL PRIMARY KEY,
            tx_id TEXT NOT NULL,
            tx_type TEXT NOT NULL,
            ref_doc TEXT NOT NULL,
            sku_code TEXT NOT NULL,
            bin_code TEXT NOT NULL DEFAULT '',
            unit TEXT NOT NULL,
            qty BIGINT NOT NULL,
            user_name TEXT NOT NULL,
            note TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(tx_id, sku_code, bin_code, unit)
        );
        CREATE TABLE IF NOT EXISTS wms_archive (
            id BIGSERIAL PRIMARY KEY,
            kind TEXT NOT NULL,
            ts BIGINT NOT NULL DEFAULT 0,
            payload_json TEXT NOT NULL,
            archived_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_wms_archive_kind_ts ON wms_archive (kind, ts DESC);
    "#;
    let mut schema_ok = false;
    let mut last_schema_err = String::new();
    for attempt in 1..=3 {
        match sqlx::raw_sql(schema).execute(pool).await {
            Ok(_) => { schema_ok = true; break; }
            Err(e) => {
                last_schema_err = format!("{:?}", e);
                eprintln!("Inisialisasi skema PostgreSQL gagal (percobaan {}/3): {}", attempt, last_schema_err);
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        }
    }
    if !schema_ok {
        panic!("Gagal inisialisasi skema PostgreSQL: {}", last_schema_err);
    }

    let seed_skus = [
        ("PBA0001", "BALIAN Glass Still (330 ml x 12)", "KTN", 40_i64),
        ("PBA0002", "BALIAN Glass Sparkling (330 ml x 12)", "KTN", 40_i64),
        ("PBA0003", "BALIAN Glass Sparkling (750 ml x 6)", "KTN", 50_i64),
        ("PBA0004", "BALIAN Glass Still (750 ml x 6)", "KTN", 60_i64),
        ("PBA0005", "BALIAN Crate Still 330 ml (Deposit)", "PCS", 40_i64),
        ("PBA0006", "BALIAN Crate Sparkling 330 ml (Deposit)", "PCS", 48_i64),
        ("PBA0007", "BALIAN Crate Still 750 ml (Deposit)", "PCS", 60_i64),
        ("PBA0008", "BALIAN Crate Sparkling 750 ml (Deposit)", "PCS", 45_i64),
        ("PBA0009", "BALIAN Return Bottle Glass 330 ml (Deposit)", "PCS", 36_i64),
        ("PBA0248", "BALIAN Glass Still (330 ml x 20)", "CRT", 100_i64),
        ("PBA0249", "BALIAN Glass Sparkling (330 ml x 20)", "CRT", 100_i64),
        ("PBA0250", "BALIAN Glass Still (750 ml x 12)", "CRT", 80_i64),
        ("PBA0251", "BALIAN Glass Sparkling (750 ml x 12)", "CRT", 120_i64),
        ("PBA0252", "BALIAN Return Bottle Glass 750 ml (Deposit)", "PCS", 90_i64),
    ];
    for (code, name, unit, cap) in seed_skus {
        let _ = sqlx::query("INSERT INTO skus (code, name, default_unit, pallet_cap) VALUES ($1, $2, $3, $4) ON CONFLICT (code) DO NOTHING")
            .bind(code).bind(name).bind(unit).bind(cap).execute(pool).await;
    }

    let seed_bins = [
        ("CS1-04-R01-L01-A", "CS1", "A"), ("CS1-04-R01-L01-B", "CS1", "B"),
        ("CS1-04-R02-L01-A", "CS1", "A"), ("CS1-04-R02-L01-B", "CS1", "B"),
        ("CS2-05-R01-L02-A", "CS2", "A"), ("CS2-05-R01-L02-B", "CS2", "B"),
        ("DRY1-01-R01-L01-A", "DRY1", "A"), ("DRY1-01-R01-L01-B", "DRY1", "B"),
    ];
    for (code, zone, depth) in seed_bins {
        let _ = sqlx::query("INSERT INTO bins (code, zone, rack_depth) VALUES ($1, $2, $3) ON CONFLICT (code) DO NOTHING")
            .bind(code).bind(zone).bind(depth).execute(pool).await;
    }

    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM users")
        .fetch_one(pool)
        .await
        .unwrap_or((0,));
    if count.0 == 0 {
        let _ = sqlx::query("INSERT INTO users (name, pin, role, permissions) VALUES ('Admin Gudang', '1234', 'ADMIN', 'stok,inbound,picking,outbound,kasir,master,admin'), ('Operator Gudang', '1111', 'STAFF', 'stok,inbound,picking,outbound'), ('Kasir Toko', '2222', 'KASIR', 'stok,kasir') ON CONFLICT (pin) DO NOTHING")
            .execute(pool).await;
    }
}

fn decode_base64(input: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits: u8 = 0;
    for b in input.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' | b'\n' | b'\r' | b' ' => continue,
            _ => continue,
        };
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    out
}

fn valid_image_magic(mime: &str, bytes: &[u8]) -> bool {
    match mime {
        "image/jpeg" => bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF,
        "image/png" => bytes.len() >= 8 && bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/webp" => bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        _ => false,
    }
}

async fn upload_media(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(req): Json<MediaUploadReq>,
) -> Result<Json<MediaUploadRes>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_authenticated_user(&state, &req_ext.0) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(ApiMsg {
                ok: false,
                message: "Login PIN user diperlukan untuk upload media".to_string(),
            }),
        ));
    }
    let raw = req.data_url.trim();
    let Some(rest) = raw.strip_prefix("data:") else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Format media tidak valid".to_string(),
            }),
        ));
    };
    let Some((mime, b64)) = rest.split_once(";base64,") else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Format base64 tidak valid".to_string(),
            }),
        ));
    };
    let mime_lc = mime.trim().to_lowercase();
    if !matches!(mime_lc.as_str(), "image/jpeg" | "image/png" | "image/webp") {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Hanya gambar JPEG, PNG, atau WebP yang diizinkan".to_string(),
            }),
        ));
    }
    let decoded = decode_base64(b64);
    if decoded.is_empty() || decoded.len() > 5 * 1024 * 1024 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Ukuran gambar maksimal 5 MB".to_string(),
            }),
        ));
    }
    if !valid_image_magic(&mime_lc, &decoded) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Isi file tidak sesuai format gambar".to_string(),
            }),
        ));
    }
    let id = format!("M-{}", Uuid::new_v4().simple());
    let now = Utc::now().to_rfc3339();
    sqlx::query("INSERT INTO wms_media (id, mime, data_base64, created_at) VALUES ($1, $2, $3, $4)")
        .bind(&id)
        .bind(&mime_lc)
        .bind(b64)
        .bind(&now)
        .execute(&state.pool)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiMsg {
                    ok: false,
                    message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                }),
            )
        })?;
    Ok(Json(MediaUploadRes {
        ok: true,
        url: format!("/api/media/{}", id),
        id,
    }))
}

async fn get_media(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let row: Option<(String, String)> =
        sqlx::query_as("SELECT mime, data_base64 FROM wms_media WHERE id = $1")
            .bind(&id)
            .fetch_optional(&state.pool)
            .await
            .unwrap_or(None);
    match row {
        Some((mime, b64)) => {
            let bytes = decode_base64(&b64);
            let mut headers = HeaderMap::new();
            if let Ok(v) = mime.parse() {
                headers.insert(header::CONTENT_TYPE, v);
            }
            headers.insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
            headers.insert(
                header::CACHE_CONTROL,
                "public, max-age=31536000".parse().unwrap(),
            );
            (StatusCode::OK, headers, bytes).into_response()
        }
        None => (StatusCode::NOT_FOUND, "Media tidak ditemukan").into_response(),
    }
}

#[derive(Deserialize)]
struct StateQuery {
    since_rev: Option<i64>,
}

async fn get_wms_state(
    State(state): State<AppState>,
    Query(q): Query<StateQuery>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
) -> Json<StateRes> {
    let is_admin = req_is_admin(&req_ext.0);
    if let Some(since) = q.since_rev {
        if since > 0 {
            if let Ok(Some((rev,))) =
                sqlx::query_as::<_, (i64,)>("SELECT rev FROM wms_state WHERE id = 1")
                    .fetch_optional(&state.pool)
                    .await
            {
                if rev == since {
                    return Json(StateRes {
                        ok: true,
                        rev,
                        db: None,
                    });
                }
            }
        }
    }
    let row: Option<(i64, String)> =
        sqlx::query_as("SELECT rev, db_json FROM wms_state WHERE id = 1")
            .fetch_optional(&state.pool)
            .await
            .unwrap_or(None);
    match row {
        Some((rev, raw)) => {
            let mut db: Option<Value> = serde_json::from_str(&raw).ok();
            if !is_admin {
                if let Some(ref mut v) = db {
                    redact_users_pins(v);
                }
            }
            Json(StateRes { ok: true, rev, db })
        }
        None => Json(StateRes {
            ok: true,
            rev: 0,
            db: None,
        }),
    }
}

fn json_arr_len(v: &Value, key: &str) -> usize {
    v.get(key)
        .and_then(|x| x.as_array())
        .map(|a| a.len())
        .unwrap_or(0)
}

async fn save_wms_state(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(mut req): Json<SaveStateReq>,
) -> Result<Json<StateRes>, (StatusCode, Json<ApiMsg>)> {
    let tx_key_clean = req.tx_key.as_deref().map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    if let Some(ref k) = tx_key_clean {
        let now_ts = Utc::now().timestamp();
        let cache = state.idemp_keys.read().await;
        if let Some(&(saved_rev, exp)) = cache.get(k) {
            if exp > now_ts {
                return Ok(Json(StateRes { ok: true, rev: saved_rev, db: None }));
            }
        }
    }
    if !req.db.is_object()
        || !req.db.get("bins").map(|v| v.is_array()).unwrap_or(false)
        || !req.db.get("users").map(|v| v.is_array()).unwrap_or(false)
        || !req.db.get("ledger").map(|v| v.is_array()).unwrap_or(false)
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Struktur data WMS tidak valid (ditolak demi keamanan stok)".to_string(),
            }),
        ));
    }
    if let Some(bins) = req.db.get("bins").and_then(|v| v.as_array()) {
        for b in bins {
            if let Some(contents) = b.get("contents").and_then(|c| c.as_array()) {
                for item in contents {
                    if let Some(q) = item.get("qty").and_then(|x| x.as_f64()) {
                        if !q.is_finite() || q < 0.0 {
                            return Err((
                                StatusCode::BAD_REQUEST,
                                Json(ApiMsg {
                                    ok: false,
                                    message: "Qty stok tidak boleh negatif atau tidak valid".to_string(),
                                }),
                            ));
                        }
                    }
                }
            }
        }
    }
    let is_admin = req_is_admin(&req_ext.0);
    let mut db_str = serde_json::to_string(&req.db).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    let now = Utc::now().to_rfc3339();
    let mut tx = state.pool.begin().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    let existing: Option<(i64, String)> =
        sqlx::query_as("SELECT rev, db_json FROM wms_state WHERE id = 1 FOR UPDATE")
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiMsg {
                        ok: false,
                        message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                    }),
                )
            })?;

    let new_rev = match existing {
        None => {
            sqlx::query("INSERT INTO wms_state (id, rev, db_json, updated_at) VALUES (1, 1, $1, $2)")
                .bind(&db_str)
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiMsg {
                            ok: false,
                            message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                        }),
                    )
                })?;
            1
        }
        Some((cur_rev, cur_raw)) => {
            if !req_is_authenticated_user(&state, &req_ext.0) {
                return Err((
                    StatusCode::UNAUTHORIZED,
                    Json(ApiMsg {
                        ok: false,
                        message: "Login PIN user diperlukan sebelum menyimpan data".to_string(),
                    }),
                ));
            }
            if req.force.unwrap_or(false) && !is_admin {
                return Err((
                    StatusCode::FORBIDDEN,
                    Json(ApiMsg {
                        ok: false,
                        message: "Hanya Admin yang boleh melakukan force overwrite".to_string(),
                    }),
                ));
            }
            if !req.force.unwrap_or(false) && req.base_rev != cur_rev {
                return Err((
                    StatusCode::CONFLICT,
                    Json(ApiMsg {
                        ok: false,
                        message: "CONFLICT".to_string(),
                    }),
                ));
            }
            // Server-side role enforcement: non-Admin cannot alter users/products or shrink audit/ledger/so/kasirSales
            if !is_admin {
                if let Ok(cur_db) = serde_json::from_str::<Value>(&cur_raw) {
                    if !users_metadata_equal(cur_db.get("users"), req.db.get("users")) {
                        return Err((
                            StatusCode::FORBIDDEN,
                            Json(ApiMsg {
                                ok: false,
                                message: "Hanya Admin yang boleh mengubah data user/PIN/hak akses".to_string(),
                            }),
                        ));
                    }
                    if (cur_db.get("maxDevicesPerUser").is_some() && cur_db.get("maxDevicesPerUser") != req.db.get("maxDevicesPerUser"))
                        || (cur_db.get("sessionLimitMode").is_some() && cur_db.get("sessionLimitMode") != req.db.get("sessionLimitMode"))
                    {
                        return Err((
                            StatusCode::FORBIDDEN,
                            Json(ApiMsg {
                                ok: false,
                                message: "Hanya Admin yang boleh mengubah batas perangkat login".to_string(),
                            }),
                        ));
                    }
                    if cur_db.get("products").is_some() && cur_db.get("products") != req.db.get("products") {
                        return Err((
                            StatusCode::FORBIDDEN,
                            Json(ApiMsg {
                                ok: false,
                                message: "Hanya Admin yang boleh mengubah master SKU & harga".to_string(),
                            }),
                        ));
                    }
                    for protected_arr in ["ledger", "audit", "so", "kasirSales", "workOrders", "incubations"] {
                        if json_arr_len(&req.db, protected_arr) < json_arr_len(&cur_db, protected_arr) {
                            return Err((
                                StatusCode::FORBIDDEN,
                                Json(ApiMsg {
                                    ok: false,
                                    message: format!("Hanya Admin yang boleh menghapus riwayat {}", protected_arr),
                                }),
                            ));
                        }
                    }
                    // Preserve real hashed PINs from server DB when non-Admin saves
                    if let (Some(cur_users), Some(req_obj)) = (cur_db.get("users").cloned(), req.db.as_object_mut()) {
                        req_obj.insert("users".to_string(), cur_users);
                        if let Ok(re_str) = serde_json::to_string(&req.db) {
                            db_str = re_str;
                        }
                    }
                }
            } else if let Ok(cur_db) = serde_json::from_str::<Value>(&cur_raw) {
                // Even for Admin, never overwrite real hashed PINs in DB with "__REDACTED__"
                if let (Some(cur_users), Some(req_users)) = (
                    cur_db.get("users").and_then(|x| x.as_array()),
                    req.db.get_mut("users").and_then(|x| x.as_array_mut()),
                ) {
                    let mut changed = false;
                    for ru in req_users.iter_mut() {
                        if let Some(obj) = ru.as_object_mut() {
                            let p = obj.get("pin").and_then(|x| x.as_str()).unwrap_or("");
                            if p.is_empty() || p == "__REDACTED__" {
                                let rid = obj.get("id").and_then(|x| x.as_str()).unwrap_or("");
                                if let Some(cu) = cur_users.iter().find(|c| c.get("id").and_then(|x| x.as_str()) == Some(rid)) {
                                    if let Some(cp) = cu.get("pin").cloned() {
                                        obj.insert("pin".to_string(), cp);
                                        changed = true;
                                    }
                                }
                            }
                        }
                    }
                    if changed {
                        if let Ok(re_str) = serde_json::to_string(&req.db) {
                            db_str = re_str;
                        }
                    }
                }
            }
            let next_rev = cur_rev + 1;
            sqlx::query("UPDATE wms_state SET rev = $1, db_json = $2, updated_at = $3 WHERE id = 1")
                .bind(next_rev)
                .bind(&db_str)
                .bind(&now)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiMsg {
                            ok: false,
                            message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                        }),
                    )
                })?;
            next_rev
        }
    };

    tx.commit().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    if let Some(k) = tx_key_clean {
        let now_ts = Utc::now().timestamp();
        let mut cache = state.idemp_keys.write().await;
        if cache.len() > 2000 {
            cache.retain(|_, &mut (_, exp)| exp > now_ts);
        }
        cache.insert(k, (new_rev, now_ts + 300));
    }
    Ok(Json(StateRes {
        ok: true,
        rev: new_rev,
        db: None,
    }))
}

async fn health() -> Json<ApiMsg> {
    Json(ApiMsg {
        ok: true,
        message: format!("FluxWMS Rust {} (PostgreSQL) aktif", APP_VERSION),
    })
}

async fn login(
    State(_state): State<AppState>,
    ConnectInfo(_addr): ConnectInfo<SocketAddr>,
    _headers: HeaderMap,
    Json(_payload): Json<LoginReq>,
) -> Result<Json<User>, (StatusCode, Json<ApiMsg>)> {
    if true {
        return Err((
            StatusCode::GONE,
            Json(ApiMsg {
                ok: false,
                message: "Gunakan /api/auth/pin-login".to_string(),
            }),
        ));
    }
    let state = _state;
    let addr = _addr;
    let headers = _headers;
    let payload = _payload;
    let now = Utc::now().timestamp();
    let client_key = client_rate_key("legacy_pin", &headers, addr);
    if let Some(wait) = check_rate_limit(&state, &client_key, now).await {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            Json(ApiMsg {
                ok: false,
                message: format!("Terlalu banyak percobaan. Tunggu {} detik", wait),
            }),
        ));
    }
    let user = sqlx::query_as::<_, User>(
        "SELECT id, name, pin, role, permissions FROM users WHERE pin = $1",
    )
    .bind(payload.pin.trim())
    .fetch_optional(&state.pool)
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    match user {
        Some(u) => {
            clear_auth_failure(&state, &client_key).await;
            Ok(Json(u))
        }
        None => {
            record_auth_failure(&state, client_key, now).await;
            Err((
                StatusCode::UNAUTHORIZED,
                Json(ApiMsg {
                    ok: false,
                    message: "PIN tidak ditemukan".to_string(),
                }),
            ))
        }
    }
}

async fn list_skus(State(state): State<AppState>) -> Json<Vec<Sku>> {
    Json(
        sqlx::query_as::<_, Sku>(
            "SELECT code, name, default_unit, pallet_cap FROM skus ORDER BY code",
        )
        .fetch_all(&state.pool)
        .await
        .unwrap_or_default(),
    )
}

async fn upsert_sku(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(req): Json<UpsertSkuReq>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh mengubah SKU".to_string(),
            }),
        ));
    }
    let code = req.code.trim().to_uppercase();
    let name = req.name.trim().to_string();
    let unit = req.default_unit.trim().to_uppercase();
    if code.is_empty() || name.is_empty() || req.pallet_cap <= 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Kode, nama SKU, dan kapasitas pallet (>0) wajib diisi".to_string(),
            }),
        ));
    }
    sqlx::query("INSERT INTO skus (code, name, default_unit, pallet_cap) VALUES ($1, $2, $3, $4) ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name, default_unit = EXCLUDED.default_unit, pallet_cap = EXCLUDED.pallet_cap")
        .bind(&code).bind(&name).bind(&unit).bind(req.pallet_cap).execute(&state.pool).await
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(ApiMsg { ok: false, message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() } })))?;
    Ok(Json(ApiMsg {
        ok: true,
        message: format!("SKU {} berhasil disimpan", code),
    }))
}

async fn delete_sku(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Path(code): Path<String>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh menghapus SKU".to_string(),
            }),
        ));
    }
    sqlx::query("DELETE FROM skus WHERE code = $1")
        .bind(code.trim().to_uppercase())
        .execute(&state.pool)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                }),
            )
        })?;
    Ok(Json(ApiMsg {
        ok: true,
        message: "SKU dihapus".to_string(),
    }))
}

async fn list_bins(State(state): State<AppState>) -> Json<Vec<Bin>> {
    Json(
        sqlx::query_as::<_, Bin>("SELECT code, zone, rack_depth FROM bins ORDER BY code")
            .fetch_all(&state.pool)
            .await
            .unwrap_or_default(),
    )
}

async fn upsert_bin(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(req): Json<UpsertBinReq>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh mengubah Bin".to_string(),
            }),
        ));
    }
    let code = req.code.trim().to_uppercase();
    let zone = req.zone.trim().to_uppercase();
    let depth = req.rack_depth.trim().to_uppercase();
    if code.is_empty() || zone.is_empty() || (depth != "A" && depth != "B") {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Kode bin, zona, dan posisi (A/B) wajib valid".to_string(),
            }),
        ));
    }
    sqlx::query("INSERT INTO bins (code, zone, rack_depth) VALUES ($1, $2, $3) ON CONFLICT (code) DO UPDATE SET zone = EXCLUDED.zone, rack_depth = EXCLUDED.rack_depth")
        .bind(&code).bind(&zone).bind(&depth).execute(&state.pool).await
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(ApiMsg { ok: false, message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() } })))?;
    Ok(Json(ApiMsg {
        ok: true,
        message: format!("Bin {} berhasil disimpan", code),
    }))
}

async fn delete_bin(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Path(code): Path<String>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh menghapus Bin".to_string(),
            }),
        ));
    }
    sqlx::query("DELETE FROM bins WHERE code = $1")
        .bind(code.trim().to_uppercase())
        .execute(&state.pool)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                }),
            )
        })?;
    Ok(Json(ApiMsg {
        ok: true,
        message: "Bin dihapus".to_string(),
    }))
}

async fn list_stock(State(state): State<AppState>, Query(params): Query<StockQuery>) -> Json<Vec<RackStockRow>> {
    let q = params.q.unwrap_or_default().trim().to_lowercase();
    let like = format!("%{}%", q);
    Json(sqlx::query_as::<_, RackStockRow>("SELECT r.id, r.bin_code, b.zone, b.rack_depth, r.sku_code, s.name AS sku_name, r.unit, r.qty, r.updated_at FROM rack_stock r JOIN bins b ON r.bin_code = b.code JOIN skus s ON r.sku_code = s.code WHERE r.qty > 0 AND (LOWER(r.sku_code) LIKE $1 OR LOWER(s.name) LIKE $1 OR LOWER(r.bin_code) LIKE $1 OR LOWER(b.zone) LIKE $1) ORDER BY r.bin_code, r.sku_code")
        .bind(&like).fetch_all(&state.pool).await.unwrap_or_default())
}

async fn list_kasir_stock(State(state): State<AppState>) -> Json<Vec<KasirStockRow>> {
    Json(sqlx::query_as::<_, KasirStockRow>("SELECT k.sku_code, s.name AS sku_name, k.unit, k.qty, k.updated_at FROM kasir_stock k JOIN skus s ON k.sku_code = s.code WHERE k.qty > 0 ORDER BY k.sku_code").fetch_all(&state.pool).await.unwrap_or_default())
}

async fn list_transactions(State(state): State<AppState>) -> Json<Vec<TxLog>> {
    Json(sqlx::query_as::<_, TxLog>("SELECT tx_id, tx_type, ref_doc, sku_code, bin_code, unit, qty, user_name, note, created_at FROM transactions ORDER BY id DESC LIMIT 100").fetch_all(&state.pool).await.unwrap_or_default())
}

async fn create_batch_tx(
    State(state): State<AppState>,
    Json(req): Json<BatchTxReq>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if req.items.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Item tidak boleh kosong".to_string(),
            }),
        ));
    }
    let tx_id = if req.tx_id.trim().is_empty() {
        Uuid::new_v4().to_string()
    } else {
        req.tx_id.clone()
    };
    let now = Utc::now().to_rfc3339();
    let note = req.note.unwrap_or_default();
    let mut db_tx = state.pool.begin().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    let existing: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions WHERE tx_id = $1")
        .bind(&tx_id)
        .fetch_one(&mut *db_tx)
        .await
        .unwrap_or((0,));
    if existing.0 > 0 {
        return Ok(Json(ApiMsg {
            ok: true,
            message: "Transaksi sudah pernah tercatat (idempoten)".to_string(),
        }));
    }
    for item in &req.items {
        if item.qty <= 0 {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: "Qty harus lebih dari 0".to_string(),
                }),
            ));
        }
        let bin = item.bin_code.clone().unwrap_or_default();
        if req.tx_type == "INBOUND" {
            sqlx::query("INSERT INTO rack_stock (bin_code, sku_code, unit, qty, updated_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT(bin_code, sku_code, unit) DO UPDATE SET qty = rack_stock.qty + EXCLUDED.qty, updated_at = EXCLUDED.updated_at")
                .bind(&bin).bind(&item.sku_code).bind(&item.unit).bind(item.qty).bind(&now).execute(&mut *db_tx).await
                .map_err(|e| (StatusCode::BAD_REQUEST, Json(ApiMsg { ok: false, message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() } })))?;
        } else {
            let current: Option<(i64,)> = sqlx::query_as("SELECT qty FROM rack_stock WHERE bin_code = $1 AND sku_code = $2 AND unit = $3").bind(&bin).bind(&item.sku_code).bind(&item.unit).fetch_optional(&mut *db_tx).await.unwrap_or(None);
            let avail = current.map(|c| c.0).unwrap_or(0);
            if avail < item.qty {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ApiMsg {
                        ok: false,
                        message: format!(
                            "Stok {} ({}) di {} tidak cukup (tersedia: {})",
                            item.sku_code, item.unit, bin, avail
                        ),
                    }),
                ));
            }
            sqlx::query("UPDATE rack_stock SET qty = qty - $1, updated_at = $2 WHERE bin_code = $3 AND sku_code = $4 AND unit = $5").bind(item.qty).bind(&now).bind(&bin).bind(&item.sku_code).bind(&item.unit).execute(&mut *db_tx).await.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiMsg { ok: false, message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() } })))?;
            if req.tx_type == "KASIR_TRANSFER" {
                sqlx::query("INSERT INTO kasir_stock (sku_code, unit, qty, updated_at) VALUES ($1, $2, $3, $4) ON CONFLICT(sku_code) DO UPDATE SET qty = kasir_stock.qty + EXCLUDED.qty, unit = EXCLUDED.unit, updated_at = EXCLUDED.updated_at").bind(&item.sku_code).bind(&item.unit).bind(item.qty).bind(&now).execute(&mut *db_tx).await.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiMsg { ok: false, message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() } })))?;
            }
        }
        sqlx::query("INSERT INTO transactions (tx_id, tx_type, ref_doc, sku_code, bin_code, unit, qty, user_name, note, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)")
            .bind(&tx_id).bind(&req.tx_type).bind(&req.ref_doc).bind(&item.sku_code).bind(&bin).bind(&item.unit).bind(item.qty).bind(&req.user_name).bind(&note).bind(&now).execute(&mut *db_tx).await.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiMsg { ok: false, message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() } })))?;
    }
    db_tx.commit().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    Ok(Json(ApiMsg {
        ok: true,
        message: format!("{} item transaksi berhasil disimpan", req.items.len()),
    }))
}

async fn create_kasir_sale(
    State(state): State<AppState>,
    Json(req): Json<KasirSaleReq>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if req.items.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiMsg {
                ok: false,
                message: "Keranjang kasir kosong".to_string(),
            }),
        ));
    }
    let tx_id = if req.tx_id.trim().is_empty() {
        Uuid::new_v4().to_string()
    } else {
        req.tx_id.clone()
    };
    let now = Utc::now().to_rfc3339();
    let note = req.note.unwrap_or_default();
    let mut db_tx = state.pool.begin().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    let existing: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions WHERE tx_id = $1")
        .bind(&tx_id)
        .fetch_one(&mut *db_tx)
        .await
        .unwrap_or((0,));
    if existing.0 > 0 {
        return Ok(Json(ApiMsg {
            ok: true,
            message: "Penjualan sudah tercatat".to_string(),
        }));
    }
    for item in &req.items {
        if item.qty <= 0 {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: "Qty harus lebih dari 0".to_string(),
                }),
            ));
        }
        let current: Option<(i64,)> = sqlx::query_as("SELECT qty FROM kasir_stock WHERE sku_code = $1")
            .bind(&item.sku_code)
            .fetch_optional(&mut *db_tx)
            .await
            .unwrap_or(None);
        let avail = current.map(|c| c.0).unwrap_or(0);
        if avail < item.qty {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: format!("Stok Kasir {} tidak cukup (tersedia: {})", item.sku_code, avail),
                }),
            ));
        }
        sqlx::query("UPDATE kasir_stock SET qty = qty - $1, updated_at = $2 WHERE sku_code = $3")
            .bind(item.qty)
            .bind(&now)
            .bind(&item.sku_code)
            .execute(&mut *db_tx)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiMsg {
                        ok: false,
                        message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                    }),
                )
            })?;
        sqlx::query("INSERT INTO transactions (tx_id, tx_type, ref_doc, sku_code, bin_code, unit, qty, user_name, note, created_at) VALUES ($1, 'KASIR_SALE', 'POS', $2, 'KASIR', $3, $4, $5, $6, $7)")
            .bind(&tx_id).bind(&item.sku_code).bind(&item.unit).bind(item.qty).bind(&req.user_name).bind(&note).bind(&now).execute(&mut *db_tx).await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiMsg { ok: false, message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() } })))?;
    }
    db_tx.commit().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
            }),
        )
    })?;
    Ok(Json(ApiMsg {
        ok: true,
        message: "Penjualan Kasir berhasil".to_string(),
    }))
}

async fn list_users(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
) -> Result<Json<Vec<User>>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh melihat daftar user".to_string(),
            }),
        ));
    }
    Ok(Json(
        sqlx::query_as::<_, User>(
            "SELECT id, name, pin, role, permissions FROM users ORDER BY id",
        )
        .fetch_all(&state.pool)
        .await
        .unwrap_or_default(),
    ))
}

async fn create_user(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(req): Json<UpsertUserReq>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh menambah user".to_string(),
            }),
        ));
    }
    sqlx::query("INSERT INTO users (name, pin, role, permissions) VALUES ($1, $2, $3, $4)")
        .bind(req.name.trim())
        .bind(req.pin.trim())
        .bind(req.role.trim().to_uppercase())
        .bind(req.permissions.trim())
        .execute(&state.pool)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                }),
            )
        })?;
    Ok(Json(ApiMsg {
        ok: true,
        message: "User berhasil ditambahkan".to_string(),
    }))
}

async fn update_user(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Path(id): Path<i64>,
    Json(req): Json<UpsertUserReq>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh mengubah user".to_string(),
            }),
        ));
    }
    sqlx::query("UPDATE users SET name = $1, pin = $2, role = $3, permissions = $4 WHERE id = $5")
        .bind(req.name.trim())
        .bind(req.pin.trim())
        .bind(req.role.trim().to_uppercase())
        .bind(req.permissions.trim())
        .bind(id)
        .execute(&state.pool)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                }),
            )
        })?;
    Ok(Json(ApiMsg {
        ok: true,
        message: "User berhasil diperbarui".to_string(),
    }))
}

async fn delete_user(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Path(id): Path<i64>,
) -> Result<Json<ApiMsg>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh menghapus user".to_string(),
            }),
        ));
    }
    sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(id)
        .execute(&state.pool)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiMsg {
                    ok: false,
                    message: { eprintln!("Server error: {}", e); "Permintaan gagal diproses server".to_string() },
                }),
            )
        })?;
    Ok(Json(ApiMsg {
        ok: true,
        message: "User dihapus".to_string(),
    }))
}

fn csv_escape(s: &str) -> String {
    let safe = if matches!(s.as_bytes().first(), Some(b'=' | b'+' | b'-' | b'@' | b'\t' | b'\r')) {
        format!("'{}", s)
    } else {
        s.to_string()
    };
    if safe.contains(',') || safe.contains('"') || safe.contains('\n') || safe.contains('\r') {
        format!("\"{}\"", safe.replace('"', "\"\""))
    } else {
        safe
    }
}

async fn export_stock_csv(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query_as::<_, RackStockRow>("SELECT r.id, r.bin_code, b.zone, b.rack_depth, r.sku_code, s.name AS sku_name, r.unit, r.qty, r.updated_at FROM rack_stock r JOIN bins b ON r.bin_code = b.code JOIN skus s ON r.sku_code = s.code WHERE r.qty > 0 ORDER BY r.bin_code, r.sku_code").fetch_all(&state.pool).await.unwrap_or_default();
    let mut out = String::from("Bin,Zona,Posisi,SKU,Nama_Barang,Unit,Qty,Updated_At\n");
    for r in rows {
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{}\n",
            csv_escape(&r.bin_code),
            csv_escape(&r.zone),
            csv_escape(&r.rack_depth),
            csv_escape(&r.sku_code),
            csv_escape(&r.sku_name),
            csv_escape(&r.unit),
            r.qty,
            csv_escape(&r.updated_at)
        ));
    }
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, "text/csv; charset=utf-8".parse().unwrap());
    headers.insert(
        header::CONTENT_DISPOSITION,
        "attachment; filename=\"stok-gudang.csv\"".parse().unwrap(),
    );
    (headers, out)
}

async fn export_transactions_csv(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query_as::<_, TxLog>("SELECT tx_id, tx_type, ref_doc, sku_code, bin_code, unit, qty, user_name, note, created_at FROM transactions ORDER BY id DESC LIMIT 1000").fetch_all(&state.pool).await.unwrap_or_default();
    let mut out = String::from("Created_At,Tx_Type,Ref_Doc,SKU,Bin,Unit,Qty,User,Note,Tx_ID\n");
    for r in rows {
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{}\n",
            csv_escape(&r.created_at),
            csv_escape(&r.tx_type),
            csv_escape(&r.ref_doc),
            csv_escape(&r.sku_code),
            csv_escape(&r.bin_code),
            csv_escape(&r.unit),
            r.qty,
            csv_escape(&r.user_name),
            csv_escape(&r.note),
            csv_escape(&r.tx_id)
        ));
    }
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, "text/csv; charset=utf-8".parse().unwrap());
    headers.insert(
        header::CONTENT_DISPOSITION,
        "attachment; filename=\"riwayat-transaksi.csv\"".parse().unwrap(),
    );
    (headers, out)
}

#[derive(Deserialize)]
struct ArchivePruneReq {
    keep_ledger: Option<usize>,
    keep_audit: Option<usize>,
}

#[derive(Deserialize)]
struct ArchiveListQuery {
    kind: Option<String>,
    limit: Option<i64>,
}

fn split_keep_newest(arr: Vec<Value>, keep_n: usize) -> (Vec<Value>, Vec<Value>) {
    if arr.len() <= keep_n {
        return (arr, Vec::new());
    }
    let mut indexed: Vec<(usize, i64, Value)> = arr
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            let ts = v.get("ts").and_then(|x| x.as_i64()).unwrap_or(0);
            (i, ts, v)
        })
        .collect();
    indexed.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
    let mut keep_idx: Vec<(usize, Value)> = Vec::with_capacity(keep_n);
    let mut old_items: Vec<Value> = Vec::with_capacity(indexed.len() - keep_n);
    for (rank, (orig_i, _ts, val)) in indexed.into_iter().enumerate() {
        if rank < keep_n {
            keep_idx.push((orig_i, val));
        } else {
            old_items.push(val);
        }
    }
    keep_idx.sort_by_key(|x| x.0);
    let kept = keep_idx.into_iter().map(|x| x.1).collect();
    (kept, old_items)
}

async fn archive_prune(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Json(req): Json<ArchivePruneReq>,
) -> Result<Json<Value>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_authenticated_user(&state, &req_ext.0) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(ApiMsg {
                ok: false,
                message: "Login PIN user diperlukan".to_string(),
            }),
        ));
    }
    if !req_is_admin(&req_ext.0) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiMsg {
                ok: false,
                message: "Hanya Admin yang boleh mengarsipkan riwayat".to_string(),
            }),
        ));
    }
    let keep_ledger = req.keep_ledger.unwrap_or(1000).clamp(100, 10000);
    let keep_audit = req.keep_audit.unwrap_or(500).clamp(50, 5000);
    let now = Utc::now().to_rfc3339();
    let mut tx = state.pool.begin().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: {
                    eprintln!("Archive begin error: {}", e);
                    "Gagal membuka transaksi arsip".to_string()
                },
            }),
        )
    })?;

    let row: Option<(i64, String)> =
        sqlx::query_as("SELECT rev, db_json FROM wms_state WHERE id = 1 FOR UPDATE")
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiMsg {
                        ok: false,
                        message: {
                            eprintln!("Archive select error: {}", e);
                            "Gagal membaca state gudang".to_string()
                        },
                    }),
                )
            })?;

    let (cur_rev, cur_raw) = match row {
        Some(r) => r,
        None => {
            return Ok(Json(serde_json::json!({
                "ok": true,
                "archived_ledger": 0,
                "archived_audit": 0,
                "rev": 0,
                "message": "Belum ada data untuk diarsipkan"
            })));
        }
    };

    let mut db_val: Value = serde_json::from_str(&cur_raw).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: "Format JSON state tidak valid".to_string(),
            }),
        )
    })?;

    let mut archived_ledger = 0usize;
    let mut archived_audit = 0usize;

    if let Some(obj) = db_val.as_object_mut() {
        for (field, keep_n) in [("ledger", keep_ledger), ("audit", keep_audit)] {
            if let Some(arr) = obj.get(field).and_then(|v| v.as_array()).cloned() {
                let (kept, old_items) = split_keep_newest(arr, keep_n);
                if !old_items.is_empty() {
                    let moved = old_items.len();
                    for item in old_items {
                        let ts = item.get("ts").and_then(|v| v.as_i64()).unwrap_or(0);
                        let payload = serde_json::to_string(&item).unwrap_or_default();
                        sqlx::query("INSERT INTO wms_archive (kind, ts, payload_json, archived_at) VALUES ($1, $2, $3, $4)")
                            .bind(field)
                            .bind(ts)
                            .bind(payload)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await
                            .map_err(|e| {
                                (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    Json(ApiMsg {
                                        ok: false,
                                        message: {
                                            eprintln!("Archive insert error: {}", e);
                                            "Gagal menyimpan arsip ke PostgreSQL".to_string()
                                        },
                                    }),
                                )
                            })?;
                    }
                    obj.insert(field.to_string(), Value::Array(kept));
                    if field == "ledger" {
                        archived_ledger = moved;
                    } else {
                        archived_audit = moved;
                    }
                }
            }
        }
    }

    let final_rev = if archived_ledger > 0 || archived_audit > 0 {
        let new_json = serde_json::to_string(&db_val).unwrap_or(cur_raw);
        let next_rev = cur_rev + 1;
        sqlx::query("UPDATE wms_state SET rev = $1, db_json = $2, updated_at = $3 WHERE id = 1")
            .bind(next_rev)
            .bind(new_json)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiMsg {
                        ok: false,
                        message: {
                            eprintln!("Archive update state error: {}", e);
                            "Gagal memperbarui state aktif".to_string()
                        },
                    }),
                )
            })?;
        next_rev
    } else {
        cur_rev
    };

    tx.commit().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiMsg {
                ok: false,
                message: {
                    eprintln!("Archive commit error: {}", e);
                    "Gagal commit arsip".to_string()
                },
            }),
        )
    })?;

    Ok(Json(serde_json::json!({
        "ok": true,
        "archived_ledger": archived_ledger,
        "archived_audit": archived_audit,
        "rev": final_rev,
        "message": format!("Arsip selesai: {} ledger & {} audit dipindahkan ke wms_archive", archived_ledger, archived_audit)
    })))
}

async fn archive_list(
    State(state): State<AppState>,
    req_ext: axum::extract::Extension<Option<SessionInfo>>,
    Query(q): Query<ArchiveListQuery>,
) -> Result<Json<Value>, (StatusCode, Json<ApiMsg>)> {
    if !req_is_authenticated_user(&state, &req_ext.0) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(ApiMsg {
                ok: false,
                message: "Login PIN user diperlukan".to_string(),
            }),
        ));
    }
    let kind = match q.kind.as_deref() {
        Some("audit") => "audit",
        _ => "ledger",
    };
    let limit = q.limit.unwrap_or(100).clamp(1, 200);
    let rows: Vec<(i64, i64, String, String)> = sqlx::query_as(
        "SELECT id, ts, payload_json, archived_at FROM wms_archive WHERE kind = $1 ORDER BY ts DESC, id DESC LIMIT $2",
    )
    .bind(kind)
    .bind(limit)
    .fetch_all(&state.pool)
    .await
    .unwrap_or_default();

    let items: Vec<Value> = rows
        .into_iter()
        .map(|(id, ts, payload_json, archived_at)| {
            let payload: Value = serde_json::from_str(&payload_json).unwrap_or(Value::String(payload_json));
            serde_json::json!({
                "id": id,
                "ts": ts,
                "archived_at": archived_at,
                "data": payload
            })
        })
        .collect();

    Ok(Json(serde_json::json!({
        "ok": true,
        "kind": kind,
        "items": items
    })))
}
