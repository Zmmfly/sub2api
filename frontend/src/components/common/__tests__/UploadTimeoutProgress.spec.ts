import { mount } from '@vue/test-utils'
import { describe, expect, it } from 'vitest'
import { createI18n } from 'vue-i18n'
import zh from '@/i18n/locales/zh/dashboard'
import UploadTimeoutProgress from '../UploadTimeoutProgress.vue'

function renderProgress(statusCode: number, received?: number | null, total?: number | null) {
  const detail = { status_code: statusCode, upload_bytes_read: received, upload_content_length: total }
  const i18n = createI18n({ legacy: false, locale: 'zh', messages: { zh: { requestThrottle: zh.requestThrottle } } })
  return mount(UploadTimeoutProgress, { props: { detail }, global: { plugins: [i18n] } })
}

describe('UploadTimeoutProgress', () => {
  it.each([
    [8.25 * 1024 ** 2, 32 * 1024 ** 2, '已接收 8.25 MiB / 32 MiB'],
    [0, 1024, '已接收 0 B / 1 KiB'],
    [512, null, '已接收 512 B，请求体总长度未知'],
    [0, undefined, '已接收 0 B，请求体总长度未知'],
  ] as const)('shows the wire bytes received (%s of %s)', (received, total, expected) => {
    expect(renderProgress(408, received, total).text()).toContain(expected)
  })

  it.each([
    [408, undefined, undefined], // Legacy or upstream timeout with no local observation.
    [408, null, 1024],
    [499, 512, 1024],
  ] as const)('hides an unmeasured or unrelated error', (status, received, total) => {
    expect(renderProgress(status, received, total).find('[data-testid="upload-timeout-progress"]').exists()).toBe(false)
  })
})
