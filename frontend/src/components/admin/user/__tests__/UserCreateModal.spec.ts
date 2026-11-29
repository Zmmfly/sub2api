import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'

import UserCreateModal from '../UserCreateModal.vue'
import { uploadRateFields } from '@/utils/requestThrottle'

const { create, showError } = vi.hoisted(() => ({ create: vi.fn(), showError: vi.fn() }))
vi.mock('@/api/admin', () => ({ adminAPI: { users: { create } } }))
vi.mock('@/stores/app', () => ({ useAppStore: () => ({ showSuccess: vi.fn(), showError }) }))
vi.mock('vue-i18n', async (importOriginal) => ({
  ...(await importOriginal<typeof import('vue-i18n')>()),
  useI18n: () => ({ t: (key: string) => key })
}))

function mountModal() {
  return mount(UserCreateModal, {
    props: { show: true },
    global: { stubs: {
      Icon: true,
      TotpStepUpDialog: true,
      BaseDialog: { template: '<div><slot /><slot name="footer" /></div>' }
    } }
  })
}

describe('UserCreateModal upload limits', () => {
  beforeEach(() => {
    create.mockReset().mockResolvedValue({})
    showError.mockReset()
  })

  it('starts each account at 2 Mbps and persists independent custom limits', async () => {
    const wrapper = mountModal()
    for (const field of uploadRateFields) {
      expect(wrapper.get<HTMLInputElement>(`[data-test="${field}"]`).element.value).toBe('2')
    }
    await wrapper.get('[data-test="request_upload_mbps"]').setValue('8')
    await wrapper.get('[data-test="user_upload_mbps"]').setValue('16')
    await wrapper.get('input[type="email"]').setValue('new@example.test')
    await wrapper.get('input[type="text"][required]').setValue('test-password')
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    expect(create).toHaveBeenCalledWith(expect.objectContaining({
      request_upload_mbps: 8, user_upload_mbps: 16
    }))
    await wrapper.setProps({ show: false })
    await wrapper.setProps({ show: true })
    for (const field of uploadRateFields) {
      expect(wrapper.get<HTMLInputElement>(`[data-test="${field}"]`).element.value).toBe('2')
    }
  })

  it('rejects a cleared upload rate before sending the creation request', async () => {
    const wrapper = mountModal()
    await wrapper.get('[data-test="user_upload_mbps"]').setValue('')
    await wrapper.get('form').trigger('submit')
    expect(create).not.toHaveBeenCalled()
    expect(showError).toHaveBeenCalledWith('requestThrottle.invalid')
  })
})
