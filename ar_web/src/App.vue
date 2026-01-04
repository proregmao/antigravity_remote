<script setup>
import { ref, onMounted } from 'vue'
import axios from 'axios'
import { 
  NConfigProvider, NGlobalStyle, NLayout, NLayoutHeader, NLayoutContent, 
  NTable, NTag, NButton, NSpace, NCard, NStatistic, NGrid, NGi, NModal,
  NTabs, NTabPane, NMessageProvider, NInput, NCheckbox, NPopconfirm,
  zhCN, dateZhCN, darkTheme
} from 'naive-ui'
import { Monitor, RefreshCcw, Terminal, Folder, Trash2 } from 'lucide-vue-next'
import RemoteTerminal from './components/RemoteTerminal.vue'
import FileExplorer from './components/FileExplorer.vue'

const devices = ref([])
const loading = ref(false)
const showTerminal = ref(false)
const activeDevice = ref(null)
const activeTab = ref('terminal')

const fetchDevices = async (isBackground = false) => {
  if (!isBackground) loading.value = true
  try {
    const res = await axios.get(`${window.location.origin}/api/devices`)
    // Replace array; Vue handles DOM updates efficiently
    devices.value = res.data
  } catch (e) {
    console.error('获取设备失败:', e)
  } finally {
    if (!isBackground) loading.value = false
  }
}

onMounted(() => {
  fetchDevices()
  // 每 5 秒静默刷新一次
  setInterval(() => fetchDevices(true), 5000)
})

const handleConnect = (device, tab = 'terminal') => {
  activeDevice.value = device
  activeTab.value = tab
  showTerminal.value = true
}

// 备注编辑逻辑
const editingDeviceId = ref(null)
const tempRemark = ref('')

const startEditRemark = (device) => {
    editingDeviceId.value = device.id
    tempRemark.value = device.remark || ''
}

const finishEditRemark = async (device) => {
    if (editingDeviceId.value !== device.id) return
    const newValue = tempRemark.value
    const oldValue = device.remark
    editingDeviceId.value = null
    
    if (newValue === oldValue) return
    
    // 乐观更新
    device.remark = newValue
    
    try {
        await axios.put(`${window.location.origin}/api/devices/${device.id}/remark`, { remark: newValue })
    } catch (e) {
        console.error(e)
        device.remark = oldValue
        // 无法使用 message，因为在外层
        alert('备注保存失败')
    }
}
// 批量操作逻辑
const selectedIds = ref([])

const handleCheckAll = (checked) => {
    if (checked) {
        selectedIds.value = devices.value.map(d => d.id)
    } else {
        selectedIds.value = []
    }
}

const handleCheck = (id, checked) => {
    if (checked) {
        selectedIds.value.push(id)
    } else {
        selectedIds.value = selectedIds.value.filter(i => i !== id)
    }
}

const handleBatchDelete = async () => {
    if (selectedIds.value.length === 0) return
    loading.value = true
    try {
        await Promise.all(selectedIds.value.map(id => axios.delete(`${window.location.origin}/api/devices/${id}`)))
        selectedIds.value = []
        await fetchDevices()
    } catch (e) {
        console.error(e)
        alert('删除操作部分或全部失败')
    } finally {
        loading.value = false
    }
}
</script>

<template>
  <n-config-provider :theme="darkTheme" :locale="zhCN" :date-locale="dateZhCN">
    <n-global-style />
    <n-message-provider>
      <n-layout style="height: 100vh">
        <n-layout-header bordered style="padding: 16px; display: flex; justify-content: space-between; align-items: center">
          <div style="font-size: 20px; font-weight: bold; display: flex; align-items: center; gap: 8px">
            <Monitor :size="24" />
            Antigravity Remote 控制中心
          </div>
          <n-button @click="() => fetchDevices(false)" :loading="loading">
            <template #icon><RefreshCcw :size="16" /></template>
            刷新资产
          </n-button>
        </n-layout-header>
        
        <n-layout-content content-style="padding: 24px;">
          <n-grid :cols="4" :x-gap="12" style="margin-bottom: 24px">
            <n-gi>
              <n-card>
                <n-statistic label="在线设备" :value="devices.filter(d => d.isOnline).length">
                  <template #prefix><Monitor :size="20" color="#18a058" /></template>
                </n-statistic>
              </n-card>
            </n-gi>
          </n-grid>

          <n-card title="受控资产列表">
            <template #header-extra>
                <n-popconfirm @positive-click="handleBatchDelete">
                    <template #trigger>
                        <n-button type="error" size="small" :disabled="selectedIds.length === 0">
                            <template #icon><Trash2 :size="16" /></template>
                            批量删除 ({{ selectedIds.length }})
                        </n-button>
                    </template>
                    确定要删除选中的 {{ selectedIds.length }} 台设备吗？
                </n-popconfirm>
            </template>
            <n-table :bordered="false" :single-line="false">
              <thead>
                <tr>
                  <th style="text-align: center; width: 40px">
                      <n-checkbox 
                        :checked="selectedIds.length > 0 && selectedIds.length === devices.length"
                        :indeterminate="selectedIds.length > 0 && selectedIds.length < devices.length"
                        @update:checked="handleCheckAll"
                      />
                  </th>
                  <th style="text-align: center">状态</th>
                  <th style="text-align: center">主机名</th>
                  <th style="text-align: center">设备 ID</th>
                  <th style="text-align: center">位置</th>
                  <th style="text-align: center">操作</th>
                  <th style="text-align: center; width: 200px">备注 (双击编辑)</th>
                  <th style="text-align: center">最后活跃时间</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="device in devices" :key="device.id">
                  <td style="text-align: center">
                      <n-checkbox 
                        :checked="selectedIds.includes(device.id)"
                        @update:checked="(v) => handleCheck(device.id, v)"
                      />
                  </td>
                  <td style="text-align: center">
                    <n-tag v-if="device.isOnline" type="success" size="small">在线</n-tag>
                    <n-tag v-else type="error" size="small">离线</n-tag>
                  </td>
                  <td style="font-weight: bold; text-align: center">{{ device.hostname }}</td>
                  <td style="font-family: monospace; color: #aaa; text-align: center">{{ device.id }}</td>
                  <td style="text-align: center">{{ device.location || '未知' }}</td>
                  <td style="text-align: center">
                    <n-space justify="center">
                      <n-button secondary type="primary" size="small" @click="handleConnect(device, 'terminal')">
                          <template #icon><Terminal :size="14" /></template>
                          终端
                      </n-button>
                      <n-button secondary type="info" size="small" @click="handleConnect(device, 'files')">
                           <template #icon><Folder :size="14" /></template>
                           文件
                      </n-button>
                    </n-space>
                  </td>
                  <td @dblclick="startEditRemark(device)" style="text-align: center; cursor: pointer" title="双击编辑">
                      <n-input 
                          v-if="editingDeviceId === device.id" 
                          v-model:value="tempRemark" 
                          size="small" 
                          autofocus 
                          @blur="finishEditRemark(device)" 
                          @keypress.enter="finishEditRemark(device)"
                      />
                      <span v-else>{{ device.remark || '-' }}</span>
                  </td>
                  <td style="text-align: center">{{ device.lastOnline }}</td>
                </tr>
                <tr v-if="devices.length === 0">
                  <td colspan="8" style="text-align: center; color: #888; padding: 40px">
                    暂无在线设备，请先启动客户端
                  </td>
                </tr>
              </tbody>
            </n-table>
          </n-card>
        </n-layout-content>
      </n-layout>

      <!-- 终端模态框 -->
      <n-modal v-model:show="showTerminal">
        <n-card
          style="width: 1000px"
          :title="`远程管理 - ${activeDevice?.hostname}`"
          :bordered="false"
          size="huge"
          role="dialog"
          aria-modal="true"
        >
          <n-tabs type="line" v-model:value="activeTab">
              <n-tab-pane name="terminal" tab="远程终端">
                  <RemoteTerminal 
                      v-if="showTerminal && activeTab === 'terminal'" 
                      :deviceId="activeDevice?.id" 
                      :deviceName="activeDevice?.hostname"
                      @close="showTerminal = false"
                  />
              </n-tab-pane>
              <n-tab-pane name="files" tab="文件管理">
                  <FileExplorer 
                      v-if="showTerminal && activeTab === 'files'"
                      :deviceId="activeDevice?.id"
                  />
              </n-tab-pane>
          </n-tabs>
        </n-card>
      </n-modal>
    </n-message-provider>
  </n-config-provider>
</template>

<style>
body {
  margin: 0;
  font-family: v-sans, system-ui, -apple-system, sans-serif;
}
</style>
