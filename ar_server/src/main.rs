mod db;
mod tls;

use ar_lib::ar_proto::{self, ar_message, RegisterResponse, ArMessage, FileRequest, file_request};
use axum::{
    extract::{ws as ax_ws, State, Path, Query, DefaultBodyLimit},
    Json, response::{Response, IntoResponse}, body::Bytes
};
use prost::Message;
use serde::Serialize;
use sqlx::SqlitePool;
use std::{net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::{mpsc, oneshot}};
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tracing::{info, error, warn};
use dashmap::DashMap;
use futures::{sink::SinkExt, stream::StreamExt};
use tokio_rustls::TlsAcceptor;
use ed25519_dalek::{Signature, VerifyingKey, Verifier};
use chrono::{FixedOffset, Utc};

struct DeviceSession {
    to_client: mpsc::UnboundedSender<ArMessage>,
    web_viewers: Arc<DashMap<String, mpsc::UnboundedSender<ArMessage>>>,
    pending_requests: Arc<DashMap<String, oneshot::Sender<ArMessage>>>,
    pending_downloads: Arc<DashMap<String, mpsc::Sender<Result<Bytes, String>>>>,
}

type Broker = Arc<DashMap<String, DeviceSession>>;

struct AppState {
    pool: SqlitePool,
    broker: Broker,
    geoip: Option<Arc<maxminddb::Reader<Vec<u8>>>>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let _ = rustls::crypto::ring::default_provider().install_default();

    let pool: SqlitePool = db::init_db("sqlite:ar_server.db").await?;
    let broker: Broker = Arc::new(DashMap::new());
    
    // 尝试加载离线 GeoIP 数据库
    let geoip = match std::fs::read("./GeoLite2-City.mmdb") {
        Ok(buffer) => {
            match maxminddb::Reader::from_source(buffer) {
                Ok(reader) => {
                    info!("加载本地 GeoIP 数据库成功 (./GeoLite2-City.mmdb)");
                    Some(Arc::new(reader))
                },
                Err(e) => {
                    warn!("GeoIP 数据库解析失败: {}", e);
                    None
                }
            }
        },
        Err(e) => {
            warn!("未找到本地 GeoIP 数据库 (./GeoLite2-City.mmdb): {}。将在需要时使用在线 API。", e);
            None
        }
    };

    let state = Arc::new(AppState { pool, broker, geoip });

    let tls_config = tls::generate_self_signed()?;
    let acceptor = TlsAcceptor::from(Arc::new(tls_config));

    info!("Antigravity Remote Server 启动中...");

    let tunnel_addr = "0.0.0.0:58090".parse::<SocketAddr>()?;
    let tunnel_listener = TcpListener::bind(tunnel_addr).await?;
    info!("隧道监听在: {}", tunnel_addr);

    let serve_dir = ServeDir::new("dist")
        .not_found_service(ServeFile::new("dist/index.html"));

    let app = axum::Router::new()
        .route("/api/devices", axum::routing::get(get_devices))
        .route("/api/devices/:id", axum::routing::delete(delete_device))
        .route("/api/devices/:id/remark", axum::routing::put(update_remark))
        .route("/api/devices/:id/files", axum::routing::get(list_files).delete(delete_file))
        .route("/api/devices/:id/files/upload", axum::routing::post(upload_file))
        .route("/api/devices/:id/files/download", axum::routing::get(download_file))
        .route("/ws/terminal/:id", axum::routing::get(terminal_handler))
        .fallback_service(serve_dir)
        .layer(CorsLayer::permissive())
        .layer(DefaultBodyLimit::max(1024 * 1024 * 1024)) // 限制 1GB
        .with_state(state.clone());
    
    let api_addr = "0.0.0.0:58091".parse::<SocketAddr>()?;
    info!("API 与 Web 服务启动在: {}", api_addr);

    let tunnel_task = async {
        loop {
            let (socket, addr) = tunnel_listener.accept().await?;
            socket.set_nodelay(true)?; // 优化：开启 nodelay 提升并发吞吐
            let acceptor = acceptor.clone();
            let state_cloned = state.clone();
            tokio::spawn(async move {
                match acceptor.accept(socket).await {
                    Ok(tls_stream) => {
                        if let Err(e) = handle_tunnel_connection(tls_stream, addr, state_cloned).await {
                             error!("来自 {} 的连接关闭: {}", addr, e);
                        }
                    }
                    Err(e) => error!("TLS 握手失败 (来自 {}): {}", addr, e),
                }
            });
        }
    };

    let cleanup_task_pool = state.pool.clone();
    let cleanup_task = async move {
        loop {
            // 每小时清理一次超过 7 天不活跃的设备
            tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
            
            let offset = FixedOffset::east_opt(8 * 3600).unwrap();
            let limit_time = (Utc::now().with_timezone(&offset) - chrono::Duration::days(7))
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();
                
            info!("执行定期清理任务，删除早于 {} 的离线设备...", limit_time);
            
            match sqlx::query("DELETE FROM devices WHERE last_online < ?")
                .bind(limit_time)
                .execute(&cleanup_task_pool)
                .await 
            {
                Ok(res) => {
                    if res.rows_affected() > 0 {
                        info!("清理完成，删除了 {} 个过期设备", res.rows_affected());
                    }
                }
                Err(e) => error!("清理任务失败: {}", e),
            }
        }
    };

    let server_task = axum::serve(tokio::net::TcpListener::bind(api_addr).await?, app);

    tokio::select! {
        res = tunnel_task => res,
        res = server_task => res.map_err(anyhow::Error::from),
        _ = cleanup_task => Ok(()),
    }?;

    Ok(())
}

#[derive(sqlx::FromRow, Clone)]
struct DeviceModel {
    id: String,
    hostname: String,
    public_key: Option<String>,
    last_online: String,
    ip_address: Option<String>,
    location: Option<String>,
    remark: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DeviceDto {
    id: String,
    hostname: String,
    public_key: Option<String>,
    last_online: String,
    ip_address: Option<String>,
    location: Option<String>,
    remark: Option<String>,
    is_online: bool,
}

async fn get_devices(State(state): State<Arc<AppState>>) -> Result<Json<Vec<DeviceDto>>, String> {
    let devices = sqlx::query_as::<_, DeviceModel>("SELECT * FROM devices ORDER BY last_online DESC")
        .fetch_all(&state.pool)
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|d| {
            let is_online = state.broker.contains_key(&d.id);
            DeviceDto {
                id: d.id,
                hostname: d.hostname,
                public_key: d.public_key,
                last_online: d.last_online,
                ip_address: d.ip_address,
                location: d.location,
                remark: d.remark,
                is_online,
            }
        })
        .collect();
    Ok(Json(devices))
}

#[derive(serde::Deserialize)]
struct RemarkUpdatePayload {
    remark: String,
}

async fn update_remark(
    Path(id): Path<String>,
    State(state): State<Arc<AppState>>,
    Json(payload): Json<RemarkUpdatePayload>,
) -> Result<Json<bool>, String> {
    sqlx::query("UPDATE devices SET remark = ? WHERE id = ?")
        .bind(&payload.remark)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Json(true))
}

async fn delete_device(
    Path(id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Result<Json<bool>, String> {
    sqlx::query("DELETE FROM devices WHERE id = ?")
        .bind(id)
        .execute(&state.pool)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Json(true))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FileStatDto {
    name: String,
    is_dir: bool,
    size: u64,
    mtime: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FileResponseDto {
    success: bool,
    error_msg: String,
    files: Vec<FileStatDto>,
}

#[derive(serde::Deserialize)]
struct FileListQuery {
    path: String,
}

async fn list_files(
    Path(id): Path<String>,
    Query(query): Query<FileListQuery>,
    State(state): State<Arc<AppState>>,
) -> Result<Json<FileResponseDto>, String> {
    let session = state.broker.get(&id).ok_or("设备离线")?;
    let stream_id = uuid::Uuid::new_v4().to_string();
    let (tx, rx) = oneshot::channel();
    session.pending_requests.insert(stream_id.clone(), tx);
    
    let req = ArMessage {
        msg: Some(ar_message::Msg::FileReq(FileRequest {
            stream_id: stream_id.clone(),
            r#type: file_request::Type::List.into(),
            path: query.path,
            data: vec![].into(),
            offset: 0,
        })),
    };
    
    session.to_client.send(req).map_err(|e| e.to_string())?;
    info!("已向设备 {} 发送文件请求 (stream_id: {})", id, stream_id);
    
    let res = tokio::time::timeout(std::time::Duration::from_secs(10), rx)
        .await
        .map_err(|_| "请求超时".to_string())?
        .map_err(|_| "请求被取消".to_string())?;
        
    if let Some(ar_message::Msg::FileRes(file_res)) = res.msg {
        let files: Vec<FileStatDto> = file_res.files.into_iter().map(|f| FileStatDto {
            name: f.name,
            is_dir: f.is_dir,
            size: f.size,
            mtime: f.mtime,
        }).collect();
        info!("API: 返回文件列表给 Web (success: {}, count: {})", file_res.success, files.len());
        Ok(Json(FileResponseDto { success: file_res.success, error_msg: file_res.error_msg, files }))
    } else {
        Err("无效响应".to_string())
    }
}

#[derive(serde::Deserialize)]
struct FileUploadQuery {
    path: String,
    #[serde(default)]
    offset: u64,
}


async fn delete_file(
    Path(id): Path<String>,
    Query(query): Query<FileListQuery>,
    State(state): State<Arc<AppState>>,
) -> Result<Json<FileResponseDto>, String> {
    let session = state.broker.get(&id).ok_or("设备离线")?;
    let stream_id = uuid::Uuid::new_v4().to_string();
    let (tx, rx) = oneshot::channel();
    session.pending_requests.insert(stream_id.clone(), tx);
    
    let req = ArMessage {
        msg: Some(ar_message::Msg::FileReq(FileRequest {
            stream_id: stream_id.clone(),
            r#type: file_request::Type::Remove.into(),
            path: query.path,
            data: vec![].into(),
            offset: 0,
        })),
    };
    
    session.to_client.send(req).map_err(|e| e.to_string())?;
    info!("已向设备 {} 发送删除请求 (stream_id: {})", id, stream_id);
    
    let res = tokio::time::timeout(std::time::Duration::from_secs(10), rx)
        .await
        .map_err(|_| "请求超时".to_string())?
        .map_err(|_| "请求被取消".to_string())?;
        
    if let Some(ar_message::Msg::FileRes(file_res)) = res.msg {
        Ok(Json(FileResponseDto {
            success: file_res.success,
            error_msg: file_res.error_msg,
            files: vec![],
        }))
    } else {
        Err("无效的响应格式".to_string())
    }
}

async fn upload_file(
    Path(id): Path<String>,
    Query(query): Query<FileUploadQuery>,
    State(state): State<Arc<AppState>>,
    body: Bytes,
) -> Result<Json<FileResponseDto>, String> {
    let session = state.broker.get(&id).ok_or("设备离线")?;
    let stream_id = uuid::Uuid::new_v4().to_string();
    let (tx, rx) = oneshot::channel();
    session.pending_requests.insert(stream_id.clone(), tx);
    
    let chunk_len = body.len();
    let req = ArMessage {
        msg: Some(ar_message::Msg::FileReq(FileRequest {
            stream_id: stream_id.clone(),
            r#type: file_request::Type::Write.into(),
            path: query.path,
            data: body.to_vec().into(),
            offset: query.offset,
        })),
    };
    
    session.to_client.send(req).map_err(|e| e.to_string())?;
    let res = tokio::time::timeout(std::time::Duration::from_secs(120), rx)
        .await
        .map_err(|_| "上传分块超时".to_string())?
        .map_err(|_| "请求被取消".to_string())?;
        
    if let Some(ar_message::Msg::FileRes(file_res)) = res.msg {
        Ok(Json(FileResponseDto { success: file_res.success, error_msg: file_res.error_msg, files: vec![] }))
    } else {
        Err("无效响应".to_string())
    }
}
#[derive(serde::Deserialize)]
struct FileDownloadQuery {
    path: String,
}

async fn download_file(
    Path(id): Path<String>,
    Query(query): Query<FileDownloadQuery>,
    State(state): State<Arc<AppState>>,
) -> impl axum::response::IntoResponse {
    let session = match state.broker.get(&id) {
        Some(s) => s,
        None => return (axum::http::StatusCode::NOT_FOUND, "设备离线").into_response(),
    };
    
    let stream_id = uuid::Uuid::new_v4().to_string();
    // 使用 mpsc channel 进行流式接收，容量 100 意味着可以缓冲 100 个 chunk
    let (tx, rx) = mpsc::channel(100);
    session.pending_downloads.insert(stream_id.clone(), tx);
    
    let req = ArMessage {
        msg: Some(ar_message::Msg::FileReq(FileRequest {
            stream_id: stream_id.clone(),
            r#type: file_request::Type::Read.into(),
            path: query.path.clone(),
            data: vec![].into(),
            offset: 0,
        })),
    };
    
    if session.to_client.send(req).is_err() {
        return (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "发送请求失败").into_response();
    }
    
    // 构建流
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let body = axum::body::Body::from_stream(stream);

    let filename = std::path::Path::new(&query.path).file_name().unwrap_or_default().to_string_lossy().to_string();
    // 如果是目录，服务端(Client)会发zip，我们目前无法预知，除非 Client 第一个包告诉我们。
    // 现阶段简单处理：如果 Client 发送 zip magic header，我们在这里改 Header 已经晚了（因为 stream 已经 start），
    // HTTP headers 必须在 body 之前发送。
    // 权衡：
    // 1. 用户体验优先：我们假设所有下载都是 application/octet-stream，浏览器通常会自动探测 content。
    // 2. 如果 query.path 看起来不像 .zip 但实际是（目录），浏览器下载的文件名可能没有 .zip 后缀。
    //    Client 可以在 Type::Read 时判断如果是 Dir，则视为下载 .zip。
    //    这里我们先简单处理：如果是目录，建议用户自己重命名，或者我们在 query 里加个参数 is_dir=true?
    //    为了不改动协议太多，我们暂时只设置通用的 header。
    
    let headers = [
        (axum::http::header::CONTENT_TYPE, "application/octet-stream"),
        (axum::http::header::CONTENT_DISPOSITION, &format!("attachment; filename=\"{}\"", filename)),
    ];

    (headers, body).into_response()
}


async fn terminal_handler(
    ws: ax_ws::WebSocketUpgrade,
    Path(id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    ws.on_upgrade(move |socket| handle_ws_terminal(socket, id, state))
}

async fn handle_ws_terminal(ws: ax_ws::WebSocket, id: String, state: Arc<AppState>) {
    let (to_web_tx, mut from_device_rx) = mpsc::unbounded_channel::<ArMessage>();
    let session_id = uuid::Uuid::new_v4().to_string();
    
    let to_client_tx = if let Some(session) = state.broker.get(&id) {
        session.web_viewers.insert(session_id.clone(), to_web_tx);
        session.to_client.clone()
    } else {
        error!("设备 {} 不在线", id);
        return;
    };

    let (mut ws_sink, mut ws_stream) = ws.split();

    let ws_tx = async move {
        while let Some(Ok(msg)) = ws_stream.next().await {
            if let ax_ws::Message::Text(t) = msg {
                 if let Ok(json) = serde_json::from_str::<serde_json::Value>(&t) {
                    if json["type"] == "webrtc" {
                        let ar_msg = ArMessage {
                            msg: Some(ar_message::Msg::WebrtcSignal(ar_proto::WebRtcSignal {
                                stream_id: "web".to_string(),
                                data: json["data"].is_string().then(|| json["data"].as_str().unwrap().to_string()).unwrap_or_else(|| json["data"].to_string()),
                            })),
                        };
                        to_client_tx.send(ar_msg).ok();
                        continue;
                    }
                    if json["type"] == "resize" {
                        let ar_msg = ArMessage {
                            msg: Some(ar_message::Msg::TtyResize(ar_proto::TtyResize {
                                stream_id: "web".to_string(),
                                cols: json["cols"].as_u64().unwrap_or(80) as u32,
                                rows: json["rows"].as_u64().unwrap_or(24) as u32,
                            })),
                        };
                        to_client_tx.send(ar_msg).ok();
                        continue;
                    }
                }
                to_client_tx.send(ArMessage {
                    msg: Some(ar_message::Msg::TtyData(ar_proto::TtyData {
                        stream_id: "web".to_string(),
                        data: t.into_bytes().into(),
                    })),
                }).ok();
            }
        }
    };

    let ws_rx = async move {
        while let Some(msg) = from_device_rx.recv().await {
            match msg.msg {
                Some(ar_message::Msg::TtyData(tty)) => {
                    let text = String::from_utf8_lossy(&tty.data).to_string();
                    if ws_sink.send(ax_ws::Message::Text(text)).await.is_err() { break; }
                }
                Some(ar_message::Msg::WebrtcSignal(sig)) => {
                    let text = serde_json::json!({
                        "type": "webrtc",
                        "data": sig.data
                    }).to_string();
                    if ws_sink.send(ax_ws::Message::Text(text)).await.is_err() { break; }
                }
                _ => {}
            }
        }
    };

    tokio::select! {
        _ = ws_tx => {},
        _ = ws_rx => {},
    }
    if let Some(session) = state.broker.get(&id) {
        session.web_viewers.remove(&session_id);
    }
}

async fn handle_tunnel_connection<S>(mut socket: S, addr: SocketAddr, state: Arc<AppState>) -> anyhow::Result<()> 
where S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static 
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // 1. 读取注册信息
    let mut header = [0u8; 13];
    socket.read_exact(&mut header).await?;
    let payload_len = u32::from_be_bytes([header[9], header[10], header[11], header[12]]) as usize;
    let mut payload = vec![0u8; payload_len];
    socket.read_exact(&mut payload).await?;

    let msg = ArMessage::decode(&payload[..])?;
    if let Some(ar_message::Msg::RegisterReq(req)) = msg.msg {
        info!("设备 {} ({}) 尝试连接", req.hostname, req.device_id);
        
        // 验签逻辑...
        // 这里简化保留原代码逻辑
        // ... (假设中间逻辑不变)
        let device_id = req.device_id.clone();
        let conn_type = req.connection_type();
        
        let pub_key_bytes = hex::decode(&req.public_key)?;
        let verifier_key = VerifyingKey::from_bytes(&pub_key_bytes.try_into().map_err(|_| anyhow::anyhow!("公钥长度错误"))?)?;
        let signature = Signature::from_bytes(&req.signature.try_into().map_err(|_| anyhow::anyhow!("签名长度错误"))?);
        verifier_key.verify(device_id.as_bytes(), &signature)?;
        
        // 获取 IP (CST+8)
        let ip_address = addr.ip().to_string();
        let offset = FixedOffset::east_opt(8 * 3600).unwrap();
        let cst_now = Utc::now().with_timezone(&offset).format("%Y-%m-%d %H:%M:%S").to_string();
        
        // 异步获取位置
        info!("正在为 IP: {} 查询地理位置...", ip_address);
        
        let location = async {
            let ip = ip_address.clone();
            // 1. 检查内网/专网 IP
            if ip.starts_with("127.") || ip.starts_with("10.") || ip.starts_with("192.168.") || ip.starts_with("100.64.") || ip.starts_with("172.") {
                 info!("识别为内部网络 IP: {}", ip);
                 return Some("内部网络/专用网".to_string());
            }

            // 2. 尝试 Vore.top (国内接口，中文，准确)
            let url_vore = format!("https://api.vore.top/api/IPdata?ip={}", ip);
            if let Ok(resp) = reqwest::get(&url_vore).await {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if json["code"].as_i64() == Some(200) {
                        // 简化格式：省 + 市 + 运营商 (去除区县)
                        let info1 = json["ipdata"]["info1"].as_str().unwrap_or("");
                        let info2 = json["ipdata"]["info2"].as_str().unwrap_or("");
                        let isp = json["ipdata"]["isp"].as_str().unwrap_or("");
                        
                        let mut loc = format!("{}{}", info1, info2);
                        if !isp.is_empty() {
                            loc.push_str(&format!(" - {}", isp));
                        }
                        
                        let loc = loc.trim().to_string();
                        if !loc.is_empty() {
                            info!("位置查询成功 (vore.top): {}", loc);
                            return Some(loc);
                        }
                    }
                }
            }
            
            // 3. 尝试 ip-api.com (支持中文)
            let url_ipapi = format!("http://ip-api.com/json/{}?lang=zh-CN", ip);
            if let Ok(resp) = reqwest::get(&url_ipapi).await {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if json["status"].as_str() == Some("success") {
                         let c = json["country"].as_str().unwrap_or("");
                         let r = json["regionName"].as_str().unwrap_or("");
                         let ct = json["city"].as_str().unwrap_or("");
                         let loc = format!("{} {} {}", c, r, ct).trim().to_string();
                         if !loc.is_empty() { 
                             info!("位置查询成功 (ip-api): {}", loc);
                             return Some(loc); 
                         }
                    }
                }
            }

            // 4. 尝试 ipinfo.io (Fallback)
            let url_ipinfo = format!("http://ipinfo.io/{}/json", ip);
            if let Ok(resp) = reqwest::get(&url_ipinfo).await {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if let Some(c) = json["country"].as_str() {
                         let r = json["region"].as_str().unwrap_or("");
                         let ct = json["city"].as_str().unwrap_or("");
                         let loc = format!("{} {} {}", c, r, ct).trim().to_string();
                         info!("位置查询成功 (ipinfo): {}", loc);
                         return Some(loc);
                    }
                }
            }
            None
        }.await;

        sqlx::query("INSERT INTO devices (id, hostname, public_key, ip_address, location, last_online) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET last_online = excluded.last_online, ip_address = excluded.ip_address, location = COALESCE(excluded.location, devices.location)")
            .bind(&device_id).bind(&req.hostname).bind(&req.public_key)
            .bind(&ip_address).bind(&location).bind(&cst_now)
            .execute(&state.pool).await?;

        
        // Define channels outside to be initialized based on logic
        let mut from_broker_rx_opt: Option<mpsc::UnboundedReceiver<ArMessage>> = None;
        let is_control = matches!(conn_type, ar_proto::ConnectionType::Control);

        if is_control {
             let (to_client_tx, from_broker_rx) = mpsc::unbounded_channel::<ArMessage>();
             from_broker_rx_opt = Some(from_broker_rx);
             
             let pending_requests = Arc::new(DashMap::new());
             let pending_downloads = Arc::new(DashMap::new());
             let web_viewers = Arc::new(DashMap::new());
             
             state.broker.insert(device_id.clone(), DeviceSession { 
                 to_client: to_client_tx.clone(), 
                 web_viewers, 
                 pending_requests: pending_requests.clone(),
                 pending_downloads: pending_downloads.clone(),
             });
             info!("设备 {} (Control) 注册成功，会话已建立", device_id);
        } else {
             // DATA connection: Must have existing session
             if !state.broker.contains_key(&device_id) {
                 warn!("设备 {} (Data) 连接拒绝：未找到主会话", device_id);
                 return Err(anyhow::anyhow!("No active control session"));
             }
             info!("设备 {} (Data) 注册成功，并入现有会话", device_id);
        }

        // 5. 发送反馈
        let res = ArMessage { msg: Some(ar_message::Msg::RegisterRes(RegisterResponse { success: true, error_msg: "".to_string() })) };
        let mut res_buf = Vec::new();
        res.encode(&mut res_buf)?;
        socket.write_u8(0x01).await?;
        socket.write_u64(0).await?;
        socket.write_u32(res_buf.len() as u32).await?;
        socket.write_all(&res_buf).await?;
        socket.flush().await?;

        info!("设备 {} ({:?}) 握手完成，开始服务...", device_id, conn_type);

        let (mut tcp_read, mut tcp_write) = tokio::io::split(socket);
        
        let client_id = device_id.clone();
        let broker_read = state.broker.clone(); // Capture broker_read for the read_task
        let pool = state.pool.clone();
        let read_task = async move {
            loop {
                let mut header = [0u8; 13];
                if tcp_read.read_exact(&mut header).await.is_err() { break; }
                let payload_len = u32::from_be_bytes([header[9], header[10], header[11], header[12]]) as usize;
                let mut payload = vec![0u8; payload_len];
                if tcp_read.read_exact(&mut payload).await.is_err() { break; }

                let ar_msg = match ArMessage::decode(&payload[..]) {
                    Ok(m) => m,
                    Err(_) => break,
                };
                info!("Tunnel Read: 收到来自设备 {} 的消息 (type: {:?}, len: {})", client_id, ar_msg.msg.as_ref().map(|m| std::mem::discriminant(m)), payload.len());
                if let Some(ar_message::Msg::FileRes(ref fr)) = ar_msg.msg {
                    info!("Tunnel Read: 收到 FileRes (stream_id: {})", fr.stream_id);
                    
                    let mut oneshot_tx = None;
                    let mut download_tx = None;
                    let mut should_remove_download_id = None;

                    if let Some(session) = broker_read.get(&client_id) {
                        if let Some((_, tx)) = session.pending_requests.remove(&fr.stream_id) {
                            oneshot_tx = Some(tx);
                        } else if let Some(tx) = session.pending_downloads.get(&fr.stream_id) {
                            download_tx = Some(tx.clone());
                        }
                    }

                    if let Some(tx) = oneshot_tx {
                        info!("Tunnel Read: 已匹配到等待中的 API 请求 (OneShot)，正在返回...");
                        tx.send(ar_msg).ok();
                    } else if let Some(tx) = download_tx {
                         info!("Tunnel Read: 已匹配到下载流 (Stream), 正在转发 chunks...");
                         if fr.success {
                             if !fr.data.is_empty() {
                                 let bytes = axum::body::Bytes::from(fr.data.clone());
                                 let _ = tx.send(Ok(bytes)).await;
                             }
                             
                             if fr.eof {
                                 info!("Tunnel Read: 下载流 EOF，移除 stream_id: {}", fr.stream_id);
                                 should_remove_download_id = Some(fr.stream_id.clone());
                             }
                         } else {
                             let _ = tx.send(Err(fr.error_msg.clone())).await;
                             should_remove_download_id = Some(fr.stream_id.clone());
                         }
                    } else {
                        warn!("Tunnel Read: 未找到挂起的请求 (可能是超时已返回) (stream_id: {})", fr.stream_id);
                    }

                    if let Some(sid) = should_remove_download_id {
                        if let Some(session) = broker_read.get(&client_id) {
                            session.pending_downloads.remove(&sid);
                        }
                    }
                } else {
                    // 1. 处理心跳: 更新数据库
                    if let Some(ar_message::Msg::Heartbeat(_)) = ar_msg.msg.as_ref() {
                         let offset = FixedOffset::east_opt(8 * 3600).unwrap();
                         let cst_now = Utc::now().with_timezone(&offset).format("%Y-%m-%d %H:%M:%S").to_string();
                         sqlx::query("UPDATE devices SET last_online = ? WHERE id = ?")
                            .bind(&cst_now)
                            .bind(&client_id)
                            .execute(&pool)
                            .await
                            .ok();
                    }
                    
                    // 2. 广播给 Web 前端 (TTY, WebRTC, Heartbeat 等)
                    if let Some(session) = broker_read.get(&client_id) {
                        for v in session.web_viewers.iter() {
                            let _ = v.value().send(ar_msg.clone());
                        }
                    }
                }
            }
            error!("设备 {} 的 read_task 意外终止", client_id);
        };

        let write_task_id = device_id.clone();
        let write_task = async move {
            if let Some(mut rx) = from_broker_rx_opt {
                while let Some(msg) = rx.recv().await { 
                    info!("Tunnel Write: 收到待发送消息 (type: {:?})", msg.msg.as_ref().map(|m| std::mem::discriminant(m)));
                    let mut b = Vec::new();
                    if msg.encode(&mut b).is_ok() {
                        let _ = tcp_write.write_u8(0x02).await; // Data帧用 0x02
                        let _ = tcp_write.write_u64(0).await;
                        let _ = tcp_write.write_u32(b.len() as u32).await;
                        let _ = tcp_write.write_all(&b).await;
                        let _ = tcp_write.flush().await;
                        info!("Tunnel Write: 消息已物理写入 Socket, 长度: {}", b.len());
                    }
                }
                error!("设备 {} 的 write_task 意外终止", write_task_id);
            } else {
                // Data connection doesn't write active commands usually, just keep socket open?
                // Or maybe just await forever
                futures::future::pending::<()>().await;
            }
        };

        tokio::select! {
            _ = read_task => {},
            _ = write_task => {},
        }
        
        if is_control {
            state.broker.remove(&device_id);
            info!("设备 {} (Control) 断开连接 (会话已清理)", device_id);
        } else {
            info!("设备 {} (Data) 断开连接", device_id);
        }
    }
    Ok(())
}
