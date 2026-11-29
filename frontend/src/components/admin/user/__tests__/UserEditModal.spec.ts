import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'

import UserEditModal from '../UserEditModal.vue'
import { uploadRateFields, type UploadRateField } from '@/utils/requestThrottle'

const { update, updateUserAttributeValues, showSuccess, showError } = vi.hoisted(() => ({
  update: vi.fn(),
  updateUserAttributeValues: vi.fn(),
  showSuccess: vi.fn(),
  showError: vi.fn()
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    users: { update },
    userAttributes: { updateUserAttributeValues }
  }
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({ showSuccess, showError })
}))

vi.mock('@/composables/useClipboard', () => ({
  useClipboard: () => ({ copyToClipboard: vi.fn() })
}))

// useStepUp pulls in the API client, which needs the real i18n instance.
vi.mock('vue-i18n', async (importOriginal) => ({
  ...(await importOriginal<typeof import('vue-i18n')>()),
  useI18n: () => ({
    t: (key: string, params?: Record<string, unknown>) =>
      params ? `${key}:${JSON.stringify(params)}` : key
  })
}))

const mountModal = (concurrency: number, rates: Partial<Record<UploadRateField, number>> = {}) => mount(UserEditModal, {
  props: {
    show: true,
    user: { id: 7, email: 'user@example.test', username: 'user', notes: '', role: 'user', concurrency, rpm_limit: 0, ...rates } as never
  },
  global: {
    stubs: {
      BaseDialog: {
        props: ['show', 'title'],
        template: '<div v-if="show"><slot /><slot name="footer" /></div>'
      },
      Select: true,
      Icon: true,
      UserAttributeForm: true,
      TotpStepUpDialog: true
    }
  }
})

describe('UserEditModal concurrency', () => {
  it.each(uploadRateFields)('saves only the edited upload limit %s', async (field) => {
    const rates = { request_upload_mbps: 5, user_upload_mbps: 25 }
    const wrapper = mountModal(3, rates)
    for (const key of uploadRateFields) {
      expect(wrapper.get<HTMLInputElement>(`[data-test="${key}"]`).element.value).toBe(String(rates[key]))
    }
    await wrapper.get(`[data-test="${field}"]`).setValue('18')
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    const payload = update.mock.calls[0][1]
    expect(payload[field]).toBe(18)
    expect(payload).not.toHaveProperty(uploadRateFields.find(key => key !== field)!)
  })

  it('omits unchanged upload limits when another field is edited after redemption', async () => {
    const wrapper = mountModal(2)
    expect(wrapper.get<HTMLInputElement>('[data-test="user_upload_mbps"]').element.value).toBe('2')
    Object.assign(wrapper.props().user!, { user_upload_mbps: 8 })
    await wrapper.get('textarea').setValue('Review completed')
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    expect(update.mock.calls[0][1]).toHaveProperty('notes', 'Review completed')
    for (const key of uploadRateFields) expect(update.mock.calls[0][1]).not.toHaveProperty(key)
  })

  beforeEach(() => {
    update.mockReset()
    updateUserAttributeValues.mockReset()
    showSuccess.mockReset()
    showError.mockReset()
    update.mockResolvedValue({})
  })

  // Regression coverage for issue #5977: the gateway treats concurrency <= 0 as
  // unlimited (AcquireUserSlot) and both the batch limits endpoint and the bulk
  // edit modal accept 0, so this dialog must not be the only place that rejects
  // it — doing so blocked every other edit on such a user.
  it('saves an unlimited (0) concurrency instead of blocking the whole form', async () => {
    const wrapper = mountModal(0)

    await wrapper.get('form').trigger('submit')
    await flushPromises()

    expect(showError).not.toHaveBeenCalled()
    expect(update).toHaveBeenCalledWith(7, expect.objectContaining({ concurrency: 0 }))
    expect(wrapper.emitted('success')).toBeTruthy()
  })

  it('still rejects a negative concurrency', async () => {
    const wrapper = mountModal(3)

    await wrapper.get('[data-test="concurrency-input"]').setValue('-1')
    await wrapper.get('form').trigger('submit')
    await flushPromises()

    expect(showError).toHaveBeenCalledWith('admin.users.concurrencyNonNegative')
    expect(update).not.toHaveBeenCalled()
  })
})
