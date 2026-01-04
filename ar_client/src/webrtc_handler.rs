use webrtc::peer_connection::policy::ice_transport_policy::RTCIceTransportPolicy;
use webrtc::api::APIBuilder;
use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::api::media_engine::MediaEngine;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::data_channel::RTCDataChannel;
use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{info, error};
use crate::handle_file_request;
use prost::Message;
use std::io::Cursor;
use byteorder::{BigEndian, ReadBytesExt};
use ar_lib::ar_proto::{self, ar_message, ArMessage, WebRtcSignal};

pub struct WebRtcHandler {
    pc: Arc<RTCPeerConnection>,
    to_server_tx: mpsc::Sender<ArMessage>,
}

impl WebRtcHandler {
    pub async fn new(to_server_tx: mpsc::Sender<ArMessage>) -> anyhow::Result<Self> {
        let mut m = MediaEngine::default();
        m.register_default_codecs()?;
        let mut r = webrtc::interceptor::registry::Registry::new();
        r = register_default_interceptors(r, &mut m)?;

        let api = APIBuilder::new()
            .with_media_engine(m)
            .with_interceptor_registry(r)
            .build();



        let config = RTCConfiguration {
            ice_servers: vec![RTCIceServer {
                urls: vec![
                    "stun:stun.l.google.com:19302".to_owned(),
                    "stun:stun.cloudflare.com:3478".to_owned(),
                    "stun:stun.xiaomi.com:3478".to_owned(),
                    "stun:stun.qq.com:3478".to_owned(),
                ],
                ..Default::default()
            }],
            ice_transport_policy: RTCIceTransportPolicy::All,
            ..Default::default()
        };

        let pc = Arc::new(api.new_peer_connection(config).await?);
        
        let to_server_tx_cloned = to_server_tx.clone();
        pc.on_ice_candidate(Box::new(move |c| {
            let to_server_tx = to_server_tx_cloned.clone();
            Box::pin(async move {
                if let Some(candidate) = c {
                    if let Ok(json) = candidate.to_json() {
                         to_server_tx.send(ArMessage {
                            msg: Some(ar_message::Msg::WebrtcSignal(WebRtcSignal { stream_id: "web".to_string(), data: serde_json::to_string(&json).unwrap_or_default() }))
                        }).await.ok();
                    }
                }
            })
        }));

        pc.on_data_channel(Box::new(move |d: Arc<RTCDataChannel>| {
            let d_cloned = Arc::clone(&d);
            info!("收到 DataChannel: {}", d.label());
            
            Box::pin(async move {
                let d_for_on_msg = Arc::clone(&d_cloned);
                d_cloned.on_message(Box::new(move |msg: DataChannelMessage| {
                    let data = msg.data.to_vec();
                    let d_for_msg = Arc::clone(&d_for_on_msg);
                    Box::pin(async move {
                                // 1. 尝试 Protobuf
                        if let Ok(ar_msg) = ArMessage::decode(&data[..]) {
                            if let Some(ar_message::Msg::FileReq(req)) = ar_msg.msg {
                                info!("P2P: 开始处理 WRITE 请求 (Protobuf), stream_id={}", req.stream_id);
                                let (tx, mut rx) = tokio::sync::mpsc::channel(32);
                                tokio::spawn(async move {
                                    crate::handle_file_request(req, tx).await;
                                });
                                
                                while let Some(msg) = rx.recv().await {
                                    let mut buf = Vec::new();
                                    if msg.encode(&mut buf).is_ok() {
                                        if let Err(e) = d_for_msg.send(&buf.into()).await {
                                            error!("P2P Send Error: {}", e);
                                            break;
                                        }
                                    }
                                }
                            }
                        } 
                        // 2. 尝试 P2P 极速二进制协议 (0x02: WRITE)
                        else if !data.is_empty() && data[0] == 0x02 && data.len() > 11 {
                            match (|| -> Result<(), anyhow::Error> {
                                // [0x02] [stream_id_len:1] [stream_id] [offset:8] [path_len:2] [path] [payload]
                                let id_len = data[1] as usize;
                                let stream_id = String::from_utf8_lossy(&data[2..2+id_len]).to_string();
                                
                                let mut cursor = std::io::Cursor::new(&data[2+id_len..]);
                                let offset = cursor.read_u64::<BigEndian>()?;
                                let path_len = cursor.read_u16::<BigEndian>()? as usize;
                                
                                let path_start = 2 + id_len + 8 + 2;
                                let path = String::from_utf8_lossy(&data[path_start..path_start+path_len]).to_string();
                                let payload = &data[path_start+path_len..];
                                
                                let req = ar_proto::FileRequest {
                                    stream_id: stream_id.clone(),
                                    r#type: ar_proto::file_request::Type::Write.into(),
                                    path,
                                    data: payload.to_vec().into(),
                                    offset,
                                };
                                
                                let d_sender = Arc::clone(&d_for_msg);
                                tokio::spawn(async move {
                                    info!("P2P: 开始处理 WRITE 请求 (Fast), stream_id={}", req.stream_id);
                                    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
                                    tokio::spawn(async move {
                                        crate::handle_file_request(req, tx).await;
                                    });

                                    // 对于 Write 请求，只会有一个响应 (eof=true)，或者出错
                                    while let Some(msg) = rx.recv().await {
                                        if let Some(ar_message::Msg::FileRes(res)) = msg.msg {
                                             let res_json = serde_json::json!({
                                                "stream_id": stream_id,
                                                "success": res.success,
                                                "error_msg": res.error_msg
                                             });
                                             info!("P2P: 正在通过 DataChannel 发送响应, stream_id={}", stream_id);
                                             let _ = d_sender.send(&res_json.to_string().into()).await;
                                             
                                             if res.eof { break; }
                                        }
                                    }
                                });

                                Ok(())
                            })() {
                                Err(e) => error!("P2P 二进制协议解析失败: {}", e),
                                Ok(_) => {}
                            }
                        }
                    })
                }));
            })
        }));

        Ok(Self { pc, to_server_tx })
    }

    pub async fn handle_signal(&self, signal_data: &str) -> anyhow::Result<()> {
        let json: serde_json::Value = serde_json::from_str(signal_data)?;
        let msg_type = json["type"].as_str().ok_or_else(|| anyhow::anyhow!("Missing type"))?;

        match msg_type {
            "offer" => {
                let sdp = json["sdp"].as_str().ok_or_else(|| anyhow::anyhow!("Missing sdp"))?;
                self.pc.set_remote_description(RTCSessionDescription::offer(sdp.to_string())?).await?;
                
                let answer = self.pc.create_answer(None).await?;
                self.pc.set_local_description(answer.clone()).await?;
                
                let json_ans = serde_json::json!({
                    "type": "answer",
                    "sdp": answer.sdp,
                });
                self.to_server_tx.send(ArMessage {
                    msg: Some(ar_message::Msg::WebrtcSignal(WebRtcSignal {
                        stream_id: "web".to_string(),
                        data: json_ans.to_string(),
                    })),
                }).await?;
            }
            "candidate" => {
                if let Some(cand) = json["candidate"].as_object() {
                    let cand_init = RTCIceCandidateInit {
                        candidate: cand["candidate"].as_str().unwrap_or("").to_string(),
                        sdp_mid: cand["sdpMid"].as_str().map(|s| s.to_string()),
                        sdp_mline_index: cand["sdpMLineIndex"].as_u64().map(|n| n as u16),
                        username_fragment: cand["usernameFragment"].as_str().map(|s| s.to_string()),
                    };
                    self.pc.add_ice_candidate(cand_init).await?;
                }
            }
            _ => {
                info!("收到未知 WebRTC 信令类型: {}", msg_type);
            }
        }
        Ok(())
    }
}
