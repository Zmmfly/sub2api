<template>
  <div v-if="detail.status_code === 408 && detail.upload_bytes_read != null" data-testid="upload-timeout-progress">
    <div class="text-sm font-medium text-gray-500 dark:text-gray-400">{{ t('requestThrottle.uploadProgress') }}</div>
    <p class="mt-1 text-sm font-medium tabular-nums text-gray-900 dark:text-white">
      <template v-if="detail.upload_content_length != null">
        {{ t('requestThrottle.uploadReceivedOfTotal', {
          received: formatTrafficBytes(detail.upload_bytes_read),
          total: formatTrafficBytes(detail.upload_content_length),
        }) }}
      </template>
      <template v-else>
        {{ t('requestThrottle.uploadReceivedUnknownSize', { received: formatTrafficBytes(detail.upload_bytes_read) }) }}
      </template>
    </p>
  </div>
</template>

<script setup lang="ts">
import { useI18n } from 'vue-i18n'
import type { UserErrorRequestDetail } from '@/types'
import { formatTrafficBytes } from '@/utils/traffic'

defineProps<{ detail: Pick<UserErrorRequestDetail, 'status_code' | 'upload_bytes_read' | 'upload_content_length'> }>()
const { t } = useI18n()
</script>
