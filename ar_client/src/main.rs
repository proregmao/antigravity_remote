mod webrtc_handler;
use ar_lib::ar_proto::{self, ar_message, ArMessage, RegisterRequest, Heartbeat};
use webrtc_handler::WebRtcHandler;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{info, error, warn};
use uuid::Uuid;
use std::os::unix::io::{FromRawFd, IntoRawFd};
use nix::pty::{openpty, Winsize};
use tokio::sync::mpsc;
use nix::unistd::{dup2, execvp, setsid};
use std::ffi::CString;
use tokio::fs::{File, read_dir};
use std::sync::Arc;
use tokio_rustls::{rustls::{ClientConfig, pki_types::ServerName, SignatureScheme}, TlsConnector};
use ed25519_dalek::{SigningKey, Signer};
use rand::RngCore;
use rand::rngs::OsRng;
use std::path::Path;
use std::time::Duration;
use machine_uid;
use mac_address;
use md5;

#[derive(Debug)]
struct NoCertificateVerification;
impl tokio_rustls::rustls::client::danger::ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[tokio_rustls::rustls::pki_types::CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: tokio_rustls::rustls::pki_types::UnixTime,
    ) -> Result<tokio_rustls::rustls::client::danger::ServerCertVerified, tokio_rustls::rustls::Error> {
        Ok(tokio_rustls::rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> Result<tokio_rustls::rustls::client::danger::HandshakeSignatureValid, tokio_rustls::rustls::Error> {
        Ok(tokio_rustls::rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> Result<tokio_rustls::rustls::client::danger::HandshakeSignatureValid, tokio_rustls::rustls::Error> {
        Ok(tokio_rustls::rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ED25519,
        ]
    }
}

async fn connect_and_register(
    device_id: &str, 
    signing_key: &SigningKey, 
    conn_type: ar_proto::ConnectionType
) -> anyhow::Result<(
    tokio::io::ReadHalf<tokio_rustls::client::TlsStream<TcpStream>>,
    tokio::io::WriteHalf<tokio_rustls::client::TlsStream<TcpStream>>
)> {
    let server_addr = "whyyhl.com:58090";
    let tcp_stream = TcpStream::connect(server_addr).await?;
    tcp_stream.set_nodelay(true)?;

    let rustls_config = ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
        .with_no_client_auth();
    
    let connector = TlsConnector::from(Arc::new(rustls_config));
    let server_name = ServerName::try_from("localhost")?.to_owned();
    let stream = connector.connect(server_name, tcp_stream).await?;

    let public_key_bytes = signing_key.verifying_key().to_bytes();
    let hostname = hostname::get()?.to_string_lossy().to_string();
    let signature = signing_key.sign(device_id.as_bytes());
    
    let reg_req = RegisterRequest {
        device_id: device_id.to_string(),
        hostname,
        public_key: hex::encode(public_key_bytes),
        signature: signature.to_bytes().to_vec().into(),
        connection_type: conn_type.into(),
    };
    
    let (mut tcp_read, mut tcp_write) = tokio::io::split(stream);

    let mut buf_reg = Vec::new();
    ArMessage { msg: Some(ar_message::Msg::RegisterReq(reg_req)) }.encode(&mut buf_reg)?;
    tcp_write.write_u8(0x01).await?;
    tcp_write.write_u64(0).await?; 
    tcp_write.write_u32(buf_reg.len() as u32).await?;
    tcp_write.write_all(&buf_reg).await?;
    tcp_write.flush().await?;
    
    let mut header = [0u8; 13];
    tcp_read.read_exact(&mut header).await?;
    let payload_len = u32::from_be_bytes([header[9], header[10], header[11], header[12]]) as usize;
    let mut payload = vec![0u8; payload_len];
    tcp_read.read_exact(&mut payload).await?;
    
    let res = ArMessage::decode(&payload[..])?;
    if let Some(ar_message::Msg::RegisterRes(reg_res)) = res.msg {
        if !reg_res.success {
            return Err(anyhow::anyhow!("注册失败: {}", reg_res.error_msg));
        }
    } else {
        return Err(anyhow::anyhow!("服务端返回了无效的注册响应"));
    }
    
    // Return the joined stream so caller can split as needed, or return split? 
    // split consumes stream and returns handles. But we used split to read/write.
    // We can recombine using helper or just return the parts.
    // tokio::io::split returns ReadHalf and WriteHalf which are not recombineable easily into TlsStream without unsplit (which is available for TcpStream but TlsStream?)
    // Actually, TlsStream does not support unsplit easily if we used tokio::io::split.
    // Wait, we can reuse the handles. We can return (ReadHalf, WriteHalf).
    Ok((tcp_read, tcp_write))
}

async fn get_identity() -> anyhow::Result<(String, SigningKey)> {
    let id_path = "device.id";
    let key_path = "device.ptr";
    
    // 计算硬件指纹 ID
    let device_id = {
        let machine_id = machine_uid::get().unwrap_or_default();
        let mac = mac_address::get_mac_address().ok().flatten().map(|m| m.to_string()).unwrap_or_default();
        
        let raw = format!("{}{}", machine_id, mac);
        if raw.trim().is_empty() {
            // 极端情况回退
            warn!("无法获取硬件特征，使用随机 UUID");
            Uuid::new_v4().to_string()
        } else {
            let digest = md5::compute(raw);
            format!("{:x}", digest)
        }
    };
    
    // 强制同步 ID 到文件
    if Path::new(id_path).exists() {
        let old = tokio::fs::read_to_string(id_path).await.unwrap_or_default();
        if old.trim() != device_id {
            info!("更新本地设备 ID (硬件指纹): {} -> {}", old.trim(), device_id);
            tokio::fs::write(id_path, &device_id).await?;
        }
    } else {
         tokio::fs::write(id_path, &device_id).await?;
    }
    
    let signing_key = if Path::new(key_path).exists() {
        let secret_bytes = tokio::fs::read(key_path).await?;
        if secret_bytes.len() == 32 {
            let secret_array: [u8; 32] = secret_bytes.try_into().unwrap();
            SigningKey::from_bytes(&secret_array)
        } else {
            let mut secret_bytes = [0u8; 32];
            OsRng.fill_bytes(&mut secret_bytes);
            tokio::fs::write(key_path, &secret_bytes).await?;
            SigningKey::from_bytes(&secret_bytes)
        }
    } else {
        let mut secret_bytes = [0u8; 32];
        OsRng.fill_bytes(&mut secret_bytes);
        tokio::fs::write(key_path, &secret_bytes).await?;
        SigningKey::from_bytes(&secret_bytes)
    };

    Ok((device_id, signing_key))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();

    let (device_id, signing_key) = get_identity().await?;
    info!("设备 ID: {}", device_id);

    loop {
        if let Err(e) = run_client(&device_id, &signing_key).await {
            error!("客户端连接断开: {}. 5秒后重试...", e);
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

async fn run_client(device_id: &str, signing_key: &SigningKey) -> anyhow::Result<()> {
    info!("正在建立控制连接 (Control)...");
    let (mut control_read, mut control_write) = connect_and_register(device_id, signing_key, ar_proto::ConnectionType::Control).await?;
    info!("控制连接建立成功");

    info!("正在建立数据连接 (Data)...");
    let (mut data_read, mut data_write) = connect_and_register(device_id, signing_key, ar_proto::ConnectionType::Data).await?;
    info!("数据连接建立成功，正在初始化本地业务环境...");

    // 2. 初始化 PTY
    let pty = openpty(None, None)?;
    let master_fd = pty.master.into_raw_fd();
    let slave_fd = pty.slave.into_raw_fd();

    unsafe {
        let flags = libc::fcntl(master_fd, libc::F_GETFL, 0);
        libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
    }

    let mut master_file_rx = unsafe { File::from_raw_fd(master_fd) };
    let mut master_file_tx = unsafe { File::from_raw_fd(libc::dup(master_fd)) };

    if unsafe { nix::unistd::fork()? }.is_child() {
        setsid()?;
        dup2(slave_fd, libc::STDIN_FILENO)?;
        dup2(slave_fd, libc::STDOUT_FILENO)?;
        dup2(slave_fd, libc::STDERR_FILENO)?;
        let _ = nix::unistd::close(master_fd);
        let shell = CString::new("/bin/bash")?;
        execvp(&shell, &[shell.clone()])?;
        unreachable!();
    }

    info!("全双工 PTY 转发已启动...");

    let (priority_tx, mut priority_rx) = tokio::sync::mpsc::channel::<ArMessage>(1024);
    let (bulk_tx, mut bulk_rx) = tokio::sync::mpsc::channel::<ArMessage>(8); // Small buffer for backpressure

    let webrtc = Arc::new(WebRtcHandler::new(priority_tx.clone()).await?);
    
    // Task A: 接收服务端数据 (Control Channel Only)
    // to_server_tx_for_read 还是只需要 bulk_tx 因为 handle_file_request 用它发送数据到 DATA connection
    // 但是 handle_file_request 是在这里被 spawn 的。
    // 服务端发来的 FileReq 会在 Control 连接上到达。
    // 所以这里的 read_task 依然处理 FileReq。
    let to_server_tx_for_read = bulk_tx.clone();
    let read_task = async move {
        loop {
            // info!("read_task: 尝试读取 13 字节头...");
            let mut header = [0u8; 13];
            if let Err(e) = control_read.read_exact(&mut header).await {
                error!("Control 读取头失败: {}", e);
                break;
            }
            info!("read_task: Header HEX: {:02x?}", header);
            let payload_len = u32::from_be_bytes([header[9], header[10], header[11], header[12]]) as usize;
            info!("read_task: 读取头成功, payload_len: {}", payload_len);
            let mut payload = vec![0u8; payload_len];
            if let Err(e) = control_read.read_exact(&mut payload).await {
                error!("Control 读取载荷失败: {}", e);
                break;
            }
            let ar_msg = match ArMessage::decode(&payload[..]) { 
                Ok(m) => m, 
                Err(e) => {
                    error!("通讯包解码失败: {}", e);
                    break;
                }
            };
            info!("read_task: 收到消息, type_discriminant: {:?}", ar_msg.msg.as_ref().map(|m| std::mem::discriminant(m)));

            match ar_msg.msg {
                Some(ar_message::Msg::WebrtcSignal(sig)) => {
                    let webrtc_cloned = webrtc.clone();
                    tokio::spawn(async move {
                        if let Err(e) = webrtc_cloned.handle_signal(&sig.data).await {
                            error!("处理 WebRTC 信令失败: {}", e);
                        }
                    });
                }
                Some(ar_message::Msg::TtyData(tty)) => {
                    let _ = master_file_tx.write_all(&tty.data).await;
                    let _ = master_file_tx.flush().await;
                }
                Some(ar_message::Msg::TtyResize(resize)) => {
                    let ws = Winsize {
                        ws_row: resize.rows as u16,
                        ws_col: resize.cols as u16,
                        ws_xpixel: 0,
                        ws_ypixel: 0,
                    };
                    unsafe { libc::ioctl(master_fd, libc::TIOCSWINSZ, &ws); }
                }
                Some(ar_message::Msg::FileReq(req)) => {
                    let stream_id = req.stream_id.clone();
                    let tx = to_server_tx_for_read.clone();
                    tokio::spawn(async move {
                         handle_file_request(req, tx).await;
                         // info!("通过隧道发送文件响应: stream_id={}", stream_id); // moved inside
                    });
                }
                _ => {}
            }
        }
        error!("read_task 已停止 (服务端断开)");
        anyhow::Result::<()>::Ok(())
    };

    // Task B: PTY 读取
    let to_server_tx_for_pty = priority_tx.clone();
    let pty_read_task = async move {
        let mut buf = [0u8; 4096];
        loop {
            let n = match master_file_rx.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                Ok(_) => break,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
                Err(_) => break,
            };
            to_server_tx_for_pty.send(ArMessage {
                msg: Some(ar_message::Msg::TtyData(ar_proto::TtyData {
                    stream_id: "client".to_string(),
                    data: buf[..n].to_vec().into(),
                })),
            }).await.ok();
        }
        anyhow::Result::<()>::Ok(())
    };

    // Task C1: Control TCP 写入 (Priority Queue)
    let control_write_task = async move { 
        while let Some(msg) = priority_rx.recv().await {
            let mut b = Vec::new();
            if msg.encode(&mut b).is_err() { break; }
            if control_write.write_u8(0x02).await.is_err() { break; }
            if control_write.write_u64(0).await.is_err() { break; }
            if control_write.write_u32(b.len() as u32).await.is_err() { break; }
            if control_write.write_all(&b).await.is_err() { break; }
            if control_write.flush().await.is_err() { break; }
        }
        anyhow::Result::<()>::Ok(())
    };

    // Task C2: Data TCP 写入 (Bulk Queue)
    let data_write_task = async move {
        while let Some(msg) = bulk_rx.recv().await {
            let mut b = Vec::new();
            if msg.encode(&mut b).is_err() { break; }
            if data_write.write_u8(0x02).await.is_err() { break; }
            if data_write.write_u64(0).await.is_err() { break; }
            if data_write.write_u32(b.len() as u32).await.is_err() { break; }
            if data_write.write_all(&b).await.is_err() { break; }
            if data_write.flush().await.is_err() { break; }
        }
        anyhow::Result::<()>::Ok(())
    };

    // Task E: Data TCP 读取 (保活，理论上不应收到数据)
    let data_read_task = async move {
        let mut buf = [0u8; 1024];
        loop {
            match data_read.read(&mut buf).await {
                Ok(0) => break,
                Ok(_) => { /* Ignore incoming data on data channel */ },
                Err(_) => break,
            }
        }
        anyhow::Result::<()>::Ok(())
    };

    // Task D: 心跳
    let heartbeat_tx = priority_tx.clone();
    let heartbeat_task = async move {
        loop {
            tokio::time::sleep(Duration::from_secs(30)).await;
            heartbeat_tx.send(ArMessage {
                msg: Some(ar_message::Msg::Heartbeat(Heartbeat { uptime: 0 }))
            }).await.ok();
        }
    };

    tokio::select! {
        _ = read_task => info!("Control 读取任务结束"),
        _ = pty_read_task => info!("PTY任务结束"),
        _ = control_write_task => info!("Control 写入任务结束"),
        _ = data_write_task => info!("Data 写入任务结束"),
        _ = data_read_task => info!("Data 读取任务结束"),
        _ = heartbeat_task => {},
    }

    Ok(())
}

pub(crate) async fn handle_file_request(req: ar_proto::FileRequest, tx: mpsc::Sender<ArMessage>) {
    use ar_proto::{FileResponse, FileStat, file_request, ar_message, ArMessage};
    use std::io::Read;

    let stream_id = req.stream_id.clone();
    let path = req.path.clone();
    info!("收到文件请求: {:?} for path: {}", req.r#type(), path);

    match req.r#type() {
        file_request::Type::List => {
            let mut files = Vec::new();
            let res = match read_dir(&path).await {
                Ok(mut entries) => {
                    while let Ok(Some(entry)) = entries.next_entry().await {
                        let metadata = entry.metadata().await.ok();
                        files.push(FileStat {
                            name: entry.file_name().to_string_lossy().to_string(),
                            is_dir: metadata.as_ref().map(|m| m.is_dir()).unwrap_or(false),
                            size: metadata.as_ref().map(|m| m.len()).unwrap_or(0),
                            mtime: metadata.as_ref().and_then(|m| m.modified().ok())
                                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                                .map(|d| d.as_secs()).unwrap_or(0),
                        });
                    }
                    FileResponse { stream_id: stream_id.clone(), success: true, error_msg: "".to_string(), files, data: vec![].into(), eof: true }
                }
                Err(e) => FileResponse { stream_id: stream_id.clone(), success: false, error_msg: e.to_string(), files: vec![], data: vec![].into(), eof: true },
            };
            tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.ok();
        }
        file_request::Type::Remove => {
            let res_result = async {
                let metadata = tokio::fs::metadata(&path).await.map_err(|e| e.to_string())?;
                if metadata.is_dir() {
                    tokio::fs::remove_dir_all(&path).await.map_err(|e| e.to_string())?;
                } else {
                    tokio::fs::remove_file(&path).await.map_err(|e| e.to_string())?;
                }
                Ok::<(), String>(())
            }.await;

            let response = match res_result {
                Ok(_) => FileResponse {
                    stream_id: stream_id.clone(),
                    success: true,
                    error_msg: "".to_string(),
                    files: vec![],
                    data: vec![].into(),
                    eof: true,
                },
                Err(e) => FileResponse {
                    stream_id: stream_id.clone(),
                    success: false,
                    error_msg: e,
                    files: vec![],
                    data: vec![].into(),
                    eof: true,
                },
            };
            tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(response)) }).await.ok();
        }
        file_request::Type::Read => {
            let path_clone = path.clone();
            // 检查是否目录
            let is_dir = tokio::fs::metadata(&path).await.map(|m| m.is_dir()).unwrap_or(false);
            
            if is_dir {
                // 目录：zip 打包后发送 (一次性或分块)
                let res: Result<Vec<u8>, String> = tokio::task::spawn_blocking(move || {
                    let path = std::path::Path::new(&path_clone);
                    use std::io::Write;
                    let mut buffer = Vec::new(); // 这里可能很大，如果需要优化内存，需要流式 zip，目前先维持现状
                    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(&mut buffer));
                    let options = zip::write::FileOptions::default()
                        .compression_method(zip::CompressionMethod::Deflated)
                        .unix_permissions(0o755);

                    let walk_dir = walkdir::WalkDir::new(path);
                    for entry in walk_dir.into_iter().filter_map(|e| e.ok()) {
                        let path_in_zip = entry.path().strip_prefix(path).map_err(|e| e.to_string())?;
                        let path_in_zip_str = path_in_zip.to_string_lossy();
                        if path_in_zip_str.is_empty() { continue; }
                        if entry.path().is_dir() {
                            zip.add_directory(path_in_zip_str, options).map_err(|e| e.to_string())?;
                        } else {
                            zip.start_file(path_in_zip_str, options).map_err(|e| e.to_string())?;
                            let mut f = std::fs::File::open(entry.path()).map_err(|e| e.to_string())?;
                            std::io::copy(&mut f, &mut zip).map_err(|e| e.to_string())?;
                        }
                    }
                    zip.finish().map_err(|e| e.to_string())?;
                    drop(zip);
                    Ok(buffer)
                }).await.unwrap_or_else(|e| Err(e.to_string()));

                match res {
                    Ok(data) => {
                        // 分块发送 data
                        for chunk in data.chunks(16 * 1024) { // 16KB chunks
                            let res = FileResponse { 
                                stream_id: stream_id.clone(), 
                                success: true, 
                                error_msg: "".to_string(), 
                                files: vec![], 
                                data: chunk.to_vec().into(), 
                                eof: false 
                            };
                            if tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.is_err() { return; }
                        }
                        // Send EOF
                         let res = FileResponse { 
                            stream_id: stream_id.clone(), 
                            success: true, 
                            error_msg: "".to_string(), 
                            files: vec![], 
                            data: vec![].into(), 
                            eof: true 
                        };
                        tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.ok();
                    }
                    Err(e) => {
                         let res = FileResponse { stream_id: stream_id.clone(), success: false, error_msg: e.to_string(), files: vec![], data: vec![].into(), eof: true };
                         tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.ok();
                    }
                }
            } else {
                // 文件：流式读取
                let stream_id_task = stream_id.clone();
                let tx_task = tx.clone();
                
                let res = tokio::task::spawn_blocking(move || {
                    let mut file = match std::fs::File::open(&path_clone) {
                        Ok(f) => f,
                        Err(e) => return Err(e.to_string()),
                    };
                    let mut buffer = [0u8; 16 * 1024]; // 16KB buffer
                    loop {
                        match file.read(&mut buffer) {
                            Ok(0) => break, // EOF
                            Ok(n) => {
                                let res = FileResponse { 
                                    stream_id: stream_id_task.clone(), 
                                    success: true, 
                                    error_msg: "".to_string(), 
                                    files: vec![], 
                                    data: buffer[..n].to_vec().into(), 
                                    eof: false 
                                };
                                // 如果 send 失败说明连接断开
                                if tx_task.blocking_send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).is_err() {
                                    return Err("发送失败".to_string());
                                }
                            }
                            Err(e) => return Err(e.to_string()),
                        }
                    }
                    Ok(())
                }).await.unwrap_or_else(|e| Err(e.to_string()));

                match res {
                    Ok(_) => {
                         // Send EOF
                         let res = FileResponse { 
                            stream_id: stream_id.clone(), 
                            success: true, 
                            error_msg: "".to_string(), 
                            files: vec![], 
                            data: vec![].into(), 
                            eof: true 
                        };
                        tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.ok();
                    }
                    Err(e) => {
                        let res = FileResponse { stream_id: stream_id.clone(), success: false, error_msg: e.to_string(), files: vec![], data: vec![].into(), eof: true };
                        tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.ok();
                    }
                }
            }
        }
        file_request::Type::Write => {
             use tokio::fs::OpenOptions;
             use std::io::SeekFrom;
             use tokio::io::AsyncSeekExt;
             use tokio::io::AsyncWriteExt; // needed for write_all

             let res = async {
                let mut file = if req.offset == 0 {
                    OpenOptions::new().write(true).create(true).truncate(true).open(&path).await?
                } else {
                    OpenOptions::new().write(true).create(true).open(&path).await?
                };
                
                if req.offset > 0 {
                    file.seek(SeekFrom::Start(req.offset)).await?;
                }
                file.write_all(&req.data).await?;
                file.flush().await?;
                anyhow::Result::<()>::Ok(())
             }.await;

             let res = match res {
                Ok(_) => FileResponse { stream_id: stream_id.clone(), success: true, error_msg: "".to_string(), files: vec![], data: vec![].into(), eof: true },
                Err(e) => FileResponse { stream_id: stream_id.clone(), success: false, error_msg: e.to_string(), files: vec![], data: vec![].into(), eof: true },
             };
             tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.ok();
        }
        _ => {
            let res = FileResponse { stream_id: stream_id.clone(), success: false, error_msg: "未实现".to_string(), files: vec![], data: vec![].into(), eof: true };
            tx.send(ArMessage { msg: Some(ar_message::Msg::FileRes(res)) }).await.ok();
        }
    };
    info!("文件请求处理完成: stream_id={}", stream_id); // res is gone, use stream_id
}
