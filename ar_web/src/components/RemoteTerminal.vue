<script setup>
import { onMounted, onUnmounted, ref } from 'vue'
import { Terminal } from 'xterm'
import { FitAddon } from 'xterm-addon-fit'
import 'xterm/css/xterm.css'

const props = defineProps({
  deviceId: String,
  deviceName: String
})

const emit = defineEmits(['close'])

const terminalElement = ref(null)
let term = null
let fitAddon = null
let ws = null

onMounted(() => {
  // 1. 初始化 Xterm.js
  term = new Terminal({
    cursorBlink: true,
    fontSize: 14,
    fontFamily: '"Fira Code", monospace',
    theme: {
      background: '#1e1e1e'
    }
  })
  
  fitAddon = new FitAddon()
  term.loadAddon(fitAddon)
  term.open(terminalElement.value)
  fitAddon.fit()

  term.writeln(`\x1b[1;32m连接到设备: ${props.deviceName}...\x1b[0m`)

  // 2. 建立 WebSocket 连接
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  const wsUrl = `${protocol}//${window.location.host}/ws/terminal/${props.deviceId}`
  ws = new WebSocket(wsUrl)

  ws.onopen = () => {
    term.writeln('\x1b[1;32m连接已建立!\x1b[0m\r\n')
  }

  ws.onmessage = (event) => {
    // 转发 Client 输出到终端
    term.write(event.data)
  }

  ws.onclose = () => {
    term.writeln('\r\n\x1b[1;31m连接已断开。\x1b[0m')
  }

  // 3. 终端输入转发给 WebSocket
  term.onData(data => {
    if (ws && ws.readyState === WebSocket.OPEN) {
      ws.send(data)
    }
  })

  // 4. 监听终端 Resize (借用 xterm-addon-fit)
  term.onResize(({ cols, rows }) => {
    if (ws && ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ type: 'resize', cols, rows }))
    }
  })

  // 监听窗口调整
  window.addEventListener('resize', () => {
    fitAddon?.fit()
  })
})

onUnmounted(() => {
  ws?.close()
  term?.dispose()
  window.removeEventListener('resize', () => fitAddon?.fit())
})
</script>

<template>
  <div class="terminal-container">
    <div class="terminal-header">
      <span>Terminal - {{ deviceName }}</span>
      <button @click="$emit('close')">退出会话</button>
    </div>
    <div ref="terminalElement" class="xterm-wrapper"></div>
  </div>
</template>

<style scoped>
.terminal-container {
  display: flex;
  flex-direction: column;
  height: 600px;
  background: #1e1e1e;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid #333;
}

.terminal-header {
  padding: 8px 16px;
  background: #2d2d2d;
  color: #eee;
  display: flex;
  justify-content: space-between;
  align-items: center;
  font-size: 13px;
}

.terminal-header button {
  background: #ff4d4f;
  border: none;
  color: white;
  padding: 4px 12px;
  border-radius: 4px;
  cursor: pointer;
  font-size: 11px;
}

.terminal-header button:hover {
  background: #ff7875;
}

.xterm-wrapper {
  flex: 1;
  padding: 8px;
  overflow: hidden;
}

:deep(.xterm-viewport) {
    background-color: #1e1e1e !important;
}
</style>
