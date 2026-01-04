<script setup>
import { ref, onMounted, onUnmounted, watch } from 'vue'
import axios from 'axios'
import { 
  NTable, NButton, NSpace, NEmpty, NSpin, NProgress, NModal, NCard, NText, useMessage
} from 'naive-ui'
import { Folder, File as FileIcon, ArrowLeft, Upload, Download, Trash2 } from 'lucide-vue-next'

const message = useMessage()

const props = defineProps({
  deviceId: String
})

const currentPath = ref('/')
const files = ref([])
const loading = ref(false)

const fetchFiles = async (path) => {
  if (!props.deviceId) return
  loading.value = true
  try {
    console.debug('正在发起请求:', `${window.location.origin}/api/devices/${props.deviceId}/files`, { path })
    const res = await axios.get(`${window.location.origin}/api/devices/${props.deviceId}/files`, {
      params: { path }
    })
    console.log('API 完整响应:', res)
    if (res.data.success) {
      files.value = res.data.files.sort((a, b) => {
        if (a.isDir !== b.isDir) return a.isDir ? -1 : 1
        return a.name.localeCompare(b.name)
      })
      currentPath.value = path
    } else {
      message.error(`获取失败: ${res.data.errorMsg}`)
    }
  } catch (e) {
    console.error('获取文件失败:', e)
    message.error('网络错误或服务器异常')
  } finally {
    loading.value = false
  }
}

watch(() => props.deviceId, (newId) => {
    if (newId) fetchFiles('/')
    initP2P() // 重新建立 P2P
})

const enterDir = (name) => {
    const newPath = currentPath.value.endsWith('/') 
        ? currentPath.value + name 
        : currentPath.value + '/' + name
    fetchFiles(newPath)
}

const goBack = () => {
    if (currentPath.value === '/') return
    const parts = currentPath.value.split('/').filter(p => p)
    parts.pop()
    const newPath = '/' + parts.join('/')
    fetchFiles(newPath)
}

const fileInput = ref(null)
const triggerUpload = () => fileInput.value?.click()

const uploadInfo = ref({
    show: false,
    fileName: '',
    percentage: 0,
    speed: '',
    remaining: '',
    status: 'uploading', // uploading, paused, cancelled
})

let currentAbortControllers = new Set();
let remainingIndices = [];
let uploadResolve = null;
let uploadReject = null;
let activeWorkers = 0;
const CONCURRENCY = 15;

// P2P 状态
let pc = null;
let dc = null;
let signalingWs = null;
const p2pReady = ref(false);
const pendingP2pRequests = new Map();

// 生成 UUID 用于 P2P stream_id
const uuidv4 = () => {
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
        var r = Math.random() * 16 | 0, v = c == 'x' ? r : (r & 0x3 | 0x8);
        return v.toString(16);
    });
}

const pauseUpload = () => {
    uploadInfo.value.status = 'paused';
    currentAbortControllers.forEach(ctrl => ctrl.abort());
    currentAbortControllers.clear();
    message.warning('上传已暂停');
}

const resumeUpload = () => {
    uploadInfo.value.status = 'uploading';
    startWorkers();
    message.info('继续上传...');
}

const cancelUpload = () => {
    uploadInfo.value.status = 'cancelled';
    currentAbortControllers.forEach(ctrl => ctrl.abort());
    currentAbortControllers.clear();
    uploadInfo.value.show = false;
    remainingIndices = [];
    message.error('上传已取消');
    if (uploadReject) uploadReject(new Error('USER_CANCEL'));
}

// 通过 P2P DataChannel 发送请求
const p2pRequest = (req) => {
    return new Promise((resolve, reject) => {
        if (!p2pReady.value || !dc || dc.readyState !== 'open') {
            return reject(new Error('P2P_NOT_READY'));
        }
        
        const streamId = req.streamId || uuidv4();
        pendingP2pRequests.set(streamId, { resolve, reject });
        
        if (req.type === 'WRITE') {
            // 自定义极速二进制协议: [0x02][id_len][id][offset:8][path_len:2][path][payload]
            const pathBytes = new TextEncoder().encode(req.path);
            const idBytes = new TextEncoder().encode(streamId);
            const dataBytes = new Uint8Array(req.data);
            
            const totalLen = 1 + 1 + idBytes.length + 8 + 2 + pathBytes.length + dataBytes.length;
            const buf = new Uint8Array(totalLen);
            let pos = 0;
            buf[pos++] = 0x02;
            buf[pos++] = idBytes.length;
            buf.set(idBytes, pos);
            pos += idBytes.length;
            
            const dv = new DataView(buf.buffer);
            dv.setBigUint64(pos, BigInt(req.offset));
            pos += 8;
            dv.setUint16(pos, pathBytes.length);
            pos += 2;
            
            buf.set(pathBytes, pos);
            pos += pathBytes.length;
            buf.set(dataBytes, pos);
            
            dc.send(buf);
        } else {
            dc.send(JSON.stringify({
                stream_id: streamId,
                ...req
            }));
        }
        
        setTimeout(() => {
            if (pendingP2pRequests.has(streamId)) {
                pendingP2pRequests.delete(streamId);
                reject(new Error('P2P_TIMEOUT'));
            }
        }, 5000);
    });
}

const startWorkers = () => {
    const worker = async () => {
        activeWorkers++;
        while (remainingIndices.length > 0 && uploadInfo.value.status === 'uploading') {
            const index = remainingIndices.shift();
            if (index !== undefined) {
                try {
                    await uploadChunk(index);
                } catch (e) {
                    if (e.name === 'CanceledError' || axios.isCancel(e)) {
                        remainingIndices.unshift(index);
                        break; 
                    } else {
                        remainingIndices.unshift(index);
                        throw e;
                    }
                }
            }
        }
        activeWorkers--;
        if (activeWorkers === 0 && remainingIndices.length === 0 && uploadInfo.value.status === 'uploading') {
            if (uploadResolve) uploadResolve();
        }
    };

    for (let i = 0; i < CONCURRENCY; i++) {
        worker().catch(e => {
            if (uploadReject) uploadReject(e);
        });
    }
}

let uploadChunk = null;

const handleUpload = async (e) => {
    const file = e.target.files?.[0]
    if (!file) return
    
    loading.value = true
    uploadInfo.value = {
        show: true,
        fileName: file.name,
        percentage: 0,
        speed: '0 B/s',
        remaining: '--',
        status: 'uploading'
    }

    try {
        const fullPath = currentPath.value.endsWith('/') 
            ? currentPath.value + file.name 
            : currentPath.value + '/' + file.name

        const CHUNK_SIZE = 4 * 1024 * 1024; // 升级：增大到 4MB 以平衡并发开销
        const totalChunks = Math.ceil(file.size / CHUNK_SIZE);
        const startTime = Date.now();
        let loadedTotal = 0;

        uploadChunk = async (chunkIndex) => {
            const start = chunkIndex * CHUNK_SIZE;
            const end = Math.min(file.size, start + CHUNK_SIZE);
            const chunk = file.slice(start, end);
            const buffer = await chunk.arrayBuffer();

            const ctrl = new AbortController();
            currentAbortControllers.add(ctrl);

            try {
                // 优先尝试 P2P 上传
                let success = false;
                if (p2pReady.value) {
                    try {
                        await p2pRequest({
                            type: 'WRITE',
                            path: fullPath,
                            data: buffer, 
                            offset: start
                        });
                        success = true;
                    } catch (p2pErr) {
                        console.warn('P2P 上传失败，永久回退到中继模式:', p2pErr);
                        p2pReady.value = false; // 关键：一旦失败一次，后续全部走 HTTP
                    }
                }

                if (!success) {
                    await axios.post(`${window.location.origin}/api/devices/${props.deviceId}/files/upload`, buffer, {
                        params: { path: fullPath, offset: start },
                        headers: { 'Content-Type': 'application/octet-stream' },
                        signal: ctrl.signal,
                        onUploadProgress: (progressEvent) => {
                            const duration = (Date.now() - startTime) / 1000;
                            const speedBytes = duration > 0 ? (loadedTotal + progressEvent.loaded) / duration : 0;
                            uploadInfo.value.speed = formatSize(speedBytes) + '/s';
                            
                            if (speedBytes > 0) {
                                const remainingSecs = Math.round((file.size - (loadedTotal + progressEvent.loaded)) / speedBytes);
                                uploadInfo.value.remaining = remainingSecs > 60 
                                    ? `${Math.floor(remainingSecs / 60)}分${remainingSecs % 60}秒`
                                    : `${remainingSecs}秒`;
                            }
                        }
                    });
                }
                
                loadedTotal += (end - start);
                uploadInfo.value.percentage = Math.round((loadedTotal * 100) / file.size);
            } finally {
                currentAbortControllers.delete(ctrl);
            }
        };

        // 1. 发送第0块
        await uploadChunk(0);

        // 2. 极大提升并发
        remainingIndices = Array.from({ length: totalChunks - 1 }, (_, i) => i + 1);
        
        await new Promise((resolve, reject) => {
            uploadResolve = resolve;
            uploadReject = reject;
            startWorkers();
        });

        message.success(`文件 ${file.name} 上传成功`)
        fetchFiles(currentPath.value)
    } catch (err) {
        if (err.message === 'USER_CANCEL') return;
        console.error('上传失败:', err)
        const errorMsg = err.response?.data 
            ? (typeof err.response.data === 'string' ? err.response.data : JSON.stringify(err.response.data))
            : err.message
        message.error(`上传过程中出现错误: ${errorMsg}`)
    } finally {
        loading.value = false
        uploadInfo.value.show = false
        if (fileInput.value) fileInput.value.value = ''
        uploadResolve = null
        uploadReject = null
        currentAbortControllers.clear();
    }
}

const handleDownload = (file) => {
    const fullPath = currentPath.value.endsWith('/') 
        ? currentPath.value + file.name 
        : currentPath.value + '/' + file.name
        
    const url = `${window.location.origin}/api/devices/${props.deviceId}/files/download?path=${encodeURIComponent(fullPath)}`;
    window.open(url, '_blank');
}

const handleDelete = async (file) => {
    if (!confirm(`确定要删除 ${file.name} 吗？此操作不可恢复！`)) return
    try {
        const fullPath = currentPath.value.endsWith('/') ? currentPath.value + file.name : currentPath.value + '/' + file.name
        const res = await axios.delete(`${window.location.origin}/api/devices/${props.deviceId}/files`, {
            params: { path: fullPath }
        })
        if (res.data.success) {
            message.success('删除成功')
            fetchFiles(currentPath.value)
        } else {
            message.error(`删除失败: ${res.data.errorMsg}`)
        }
    } catch (e) {
        console.error(e)
        message.error('删除请求失败')
    }
}


const formatSize = (bytes) => {
    if (!bytes) return '0 B'
    const k = 1024
    const sizes = ['B', 'KB', 'MB', 'GB', 'TB']
    const i = Math.floor(Math.log(bytes) / Math.log(k))
    return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i]
}

const initP2P = () => {
    try {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
        const wsUrl = `${protocol}//${window.location.host}/ws/terminal/${props.deviceId}`
        signalingWs = new WebSocket(wsUrl)
        
        signalingWs.onmessage = async (event) => {
            let msg;
            try {
                msg = JSON.parse(event.data);
            } catch (e) {
                // 忽略非 JSON 消息 (可能是发给终端的 TTY 数据)
                return;
            }

            try {
                if (msg.type === 'webrtc') {
                    const signal = JSON.parse(msg.data);
                    if (signal.type === 'answer') {
                        await pc.setRemoteDescription(new RTCSessionDescription(signal));
                    } else if (signal.type === 'candidate' && signal.candidate) {
                        await pc.addIceCandidate(new RTCIceCandidate(signal.candidate));
                    }
                }
            } catch (e) {
                console.error('信令处理错误:', e);
            }
        }

        pc = new RTCPeerConnection({
            iceServers: [{ urls: 'stun:stun.l.google.com:19302' }]
        });

        pc.onicecandidate = ({ candidate }) => {
            if (candidate && signalingWs.readyState === WebSocket.OPEN) {
                signalingWs.send(JSON.stringify({
                    type: 'webrtc',
                    data: JSON.stringify({ type: 'candidate', candidate })
                }));
            }
        };

        dc = pc.createDataChannel('file_transfer', { ordered: true });
        dc.onopen = () => {
            console.log('P2P DataChannel 已开启');
            p2pReady.value = true;
        };
        dc.onclose = () => {
            p2pReady.value = false;
        };
        dc.onmessage = (event) => {
            try {
                const res = JSON.parse(event.data);
                const streamId = res.stream_id;
                if (pendingP2pRequests.has(streamId)) {
                    const { resolve, reject } = pendingP2pRequests.get(streamId);
                    pendingP2pRequests.delete(streamId);
                    if (res.success) resolve(res);
                    else reject(new Error(res.error_msg));
                }
            } catch (e) {}
        };

        pc.createOffer().then(async offer => {
            await pc.setLocalDescription(offer);
            const sendOffer = () => {
                if (signalingWs && signalingWs.readyState === WebSocket.OPEN) {
                    signalingWs.send(JSON.stringify({
                        type: 'webrtc',
                        data: JSON.stringify({ type: 'offer', sdp: offer.sdp })
                    }));
                } else if (signalingWs) {
                    setTimeout(sendOffer, 100);
                }
            }
            sendOffer();
        });
    } catch (e) {
        console.error('P2P 初始化失败:', e);
    }
}

onMounted(() => {
    fetchFiles('/')
    initP2P();
})

onUnmounted(() => {
    signalingWs?.close();
    pc?.close();
})
</script>

<template>
  <div class="file-explorer">
    <n-space vertical>
      <div class="toolbar">
        <n-space align="center">
          <n-button quaternary circle @click="goBack" :disabled="currentPath === '/'">
            <template #icon><ArrowLeft :size="18"/></template>
          </n-button>
          <span class="path-display">{{ currentPath }}</span>
        </n-space>
        
        <n-space>
          <input type="file" ref="fileInput" style="display: none" @change="handleUpload">
          <n-button type="info" size="small" @click="triggerUpload" :loading="loading">
             <template #icon><Upload :size="16"/></template>
             本地上传
          </n-button>
          <n-button quaternary size="small" @click="fetchFiles(currentPath)">
             刷新
          </n-button>
        </n-space>
      </div>

      <n-spin :show="loading" style="flex: 1; display: flex; flex-direction: column">
        <n-table :bordered="false" :single-line="false" size="small" style="width: 100%">
          <thead>
            <tr>
              <th>名称</th>
              <th>大小</th>
              <th>修改时间</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            <tr 
              v-for="file in files" 
              :key="file.name"
              :class="{ 'clickable-row': file.isDir }"
              @dblclick="file.isDir && enterDir(file.name)"
            >
              <td>
                <n-space align="center" :size="8">
                  <Folder v-if="file.isDir" :size="18" color="#fadb14" />
                  <FileIcon v-else :size="18" color="#a6adb4" />
                  <span 
                    :class="{ 'dir-link': file.isDir, 'file-link': !file.isDir }"
                    @click="file.isDir && enterDir(file.name)"
                  >
                    {{ file.name }}
                  </span>
                </n-space>
              </td>
              <td>{{ file.isDir ? '--' : formatSize(file.size) }}</td>
              <td style="color: #888; font-size: 12px">
                 {{ file.mtime ? new Date(file.mtime * 1000).toLocaleString() : '--' }}
              </td>
              <td>
                <n-button quaternary type="primary" size="tiny" @click="handleDownload(file)">
                    <template #icon><Download :size="14" /></template>
                    下载
                </n-button>
                <n-button quaternary type="error" size="tiny" @click="handleDelete(file)">
                    <template #icon><Trash2 :size="14" /></template>
                    删除
                </n-button>
              </td>
            </tr>
            <tr v-if="files.length === 0 && !loading">
               <td colspan="4">
                   <n-empty description="此目录为空" />
               </td>
            </tr>
          </tbody>
        </n-table>
      </n-spin>

      <!-- 上传进度弹窗 -->
      <n-modal v-model:show="uploadInfo.show" :mask-closable="false">
        <n-card
          style="width: 400px"
          title="正在上传文件"
          :bordered="false"
          size="huge"
          role="dialog"
          aria-modal="true"
        >
          <n-space vertical>
            <n-text depth="3">文件名: {{ uploadInfo.fileName }}</n-text>
            <n-progress
              type="line"
              :percentage="uploadInfo.percentage"
              :indicator-placement="'inside'"
              processing
            />
            <n-space justify="space-between">
              <n-text depth="3">速度: {{ uploadInfo.status === 'paused' ? '已暂停' : uploadInfo.speed }}</n-text>
              <n-text depth="3">剩余时间: {{ uploadInfo.status === 'paused' ? '--' : uploadInfo.remaining }}</n-text>
            </n-space>
            <n-space justify="end" :size="12" style="margin-top: 12px">
              <n-button v-if="uploadInfo.status === 'uploading'" @click="pauseUpload" quaternary size="small">
                暂停
              </n-button>
              <n-button v-if="uploadInfo.status === 'paused'" @click="resumeUpload" type="primary" size="small">
                继续
              </n-button>
              <n-button @click="cancelUpload" quaternary type="error" size="small">
                取消
              </n-button>
            </n-space>
          </n-space>
        </n-card>
      </n-modal>
    </n-space>
  </div>
</template>

<style scoped>
.file-explorer {
  padding: 16px;
  background: #000;
  height: 100%;
  min-height: 500px;
  display: flex !important;
  flex-direction: column;
  gap: 16px;
  color: #fff;
}

.toolbar {
    display: flex;
    align-items: center;
    gap: 12px;
    padding: 8px;
    background: #262626;
    border-radius: 4px;
}

.path-display {
    font-family: monospace;
    font-size: 14px;
    color: #40a9ff;
}

.dir-link {
    cursor: pointer;
    font-weight: 500;
    color: #fadb14;
}

.dir-link:hover {
    color: #fff1b8;
    text-decoration: underline;
}

.file-link {
    color: #a6adb4;
}

.clickable-row {
    cursor: pointer;
    user-select: none;
}

.clickable-row:hover {
    background-color: #262626 !important;
}
</style>
