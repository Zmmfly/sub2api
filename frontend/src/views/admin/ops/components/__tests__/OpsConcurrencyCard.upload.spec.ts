import { mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { reactive } from 'vue'
import OpsConcurrencyCard from '../OpsConcurrencyCard.vue'

const ops = vi.hoisted(() => ({
  getConcurrencyStats: vi.fn(),
  getAccountAvailabilityStats: vi.fn(),
  getUserConcurrencyStats: vi.fn(),
  getUserUploadRates: vi.fn(),
}))
vi.mock('@/api/admin/ops', () => ({ opsAPI: ops }))
vi.mock('vue-i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))
const appStore = reactive({ showLiveUploadRate: true, fetchPublicSettings: vi.fn() })
vi.mock('@/stores/app', () => ({ useAppStore: () => appStore }))

const user = (id: number, username: string, current: number, waiting = 0) => ({
  user_id: id, username, user_email: `${username}@example.test`, max_capacity: 10,
  current_in_use: current, load_percentage: current * 10, waiting_in_queue: waiting,
})
const upload = (rates: Record<string, number>) => ({ enabled: true, upload_mbps_by_user: rates })

async function mountUserView() {
  const wrapper = mount(OpsConcurrencyCard, { props: { refreshToken: 0 } })
  await vi.advanceTimersByTimeAsync(0)
  expect(ops.getUserUploadRates).not.toHaveBeenCalled()
  await wrapper.get('button[title="admin.ops.concurrency.switchToUser"]').trigger('click')
  await vi.advanceTimersByTimeAsync(0)
  return wrapper
}

describe('OpsConcurrencyCard user uploads', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.resetAllMocks()
    appStore.showLiveUploadRate = true
    vi.spyOn(document, 'hidden', 'get').mockReturnValue(false)
    ops.getConcurrencyStats.mockResolvedValue({ enabled: true, platform: {}, group: {}, account: {} })
    ops.getAccountAvailabilityStats.mockResolvedValue({ enabled: true, platform: {}, group: {}, account: {} })
    ops.getUserConcurrencyStats.mockResolvedValue({ enabled: true, user: {
      1: user(1, 'Alice', 4), 2: user(2, 'Bob', 1, 1), 3: user(3, 'Cam', 0),
    } })
  })
  afterEach(() => {
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it('sorts actual rates, shows newly uploading users, and only refreshes the lightweight sample each second', async () => {
    ops.getUserUploadRates.mockResolvedValueOnce(upload({ 2: 1.64, 3: 2, 9: 4.5 }))
      .mockResolvedValue(upload({ 1: 5.2 }))
    const wrapper = await mountUserView()
    const rows = () => wrapper.findAll('tbody tr')
    const names = () => rows().map(row => row.get('td div').text())
    const rates = () => rows().map(row => row.get('td:last-child').text())
    const sortButton = wrapper.get('th:last-child button')

    expect(names()).toEqual(['Alice', 'Bob', 'Cam', '#9'])
    expect(rates()).toEqual(['0 Mbps', '1.64 Mbps', '2 Mbps', '4.5 Mbps'])
    expect(rows()[0].get('td').text()).toContain('#1')
    expect(rows()[1].get('td').text()).toContain('#2')
    expect(rows()[3].findAll('td')[1].text()).toBe('—')
    expect(rows()[1].text()).toContain('admin.ops.concurrency.queued')
    await sortButton.trigger('click')
    expect(wrapper.get('th[aria-sort="descending"]').text()).toContain('requestThrottle.liveRate')
    expect(names()).toEqual(['#9', 'Cam', 'Bob', 'Alice'])

    await vi.advanceTimersByTimeAsync(1000)
    expect(names()).toEqual(['Alice', 'Bob'])
    expect(rates()).toEqual(['5.2 Mbps', '0 Mbps'])
    expect(ops.getUserUploadRates).toHaveBeenCalledTimes(2)
    expect(ops.getUserConcurrencyStats).toHaveBeenCalledTimes(2)

    await wrapper.get('button[title="admin.ops.concurrency.switchToPlatform"]').trigger('click')
    await vi.advanceTimersByTimeAsync(2500)
    expect(ops.getUserUploadRates).toHaveBeenCalledTimes(2)
    expect(ops.getUserUploadRates.mock.lastCall?.[0].signal.aborted).toBe(true)
    wrapper.unmount()
  })

  it('shows the username and UID for a user who starts uploading after the concurrency snapshot', async () => {
    const alice = user(1, 'Alice', 4)
    ops.getUserConcurrencyStats.mockResolvedValueOnce({ enabled: true, user: { 1: alice } })
      .mockResolvedValue({ enabled: true, user: { 1: alice, 9: user(9, 'Drew', 0) } })
    ops.getUserUploadRates.mockResolvedValueOnce(upload({})).mockResolvedValue(upload({ 9: 4.5 }))
    const wrapper = await mountUserView()
    try {
      expect(ops.getUserConcurrencyStats).toHaveBeenCalledTimes(1)
      await vi.advanceTimersByTimeAsync(1000)
      const identity = wrapper.get('tbody tr:last-child td:first-child')
      expect(identity.text()).toContain('Drew')
      expect(identity.text()).toContain('#9')
      expect(ops.getUserConcurrencyStats).toHaveBeenCalledTimes(2)

      await vi.advanceTimersByTimeAsync(2000)
      expect(ops.getUserConcurrencyStats).toHaveBeenCalledTimes(2)
    } finally {
      wrapper.unmount()
    }
  })

  it('keeps the concurrency snapshot when realtime rates are unavailable and resumes with measured zeros', async () => {
    ops.getUserUploadRates.mockRejectedValueOnce(new Error('redis unavailable')).mockResolvedValue(upload({}))
    const wrapper = await mountUserView()
    const cells = () => wrapper.findAll('tbody td:last-child')
    expect(cells().map(cell => cell.text())).toEqual(['—', '—', '—'])
    expect(cells()[0].attributes('title')).toBe('requestThrottle.liveRateUnavailable')
    await vi.advanceTimersByTimeAsync(1000)
    expect(cells().map(cell => cell.text())).toEqual(['0 Mbps', '0 Mbps'])
    expect(ops.getUserConcurrencyStats).toHaveBeenCalledTimes(1)
    wrapper.unmount()
  })

  it('honors the monitoring switch before a user opens the live view', async () => {
    ops.getConcurrencyStats.mockResolvedValue({ enabled: false, platform: {}, group: {}, account: {} })
    const wrapper = await mountUserView()
    await vi.advanceTimersByTimeAsync(2000)
    expect(ops.getUserUploadRates).not.toHaveBeenCalled()
    expect(wrapper.text()).toContain('admin.ops.concurrency.disabledHint')
    wrapper.unmount()
  })

  it('keeps active and queued users visible and stops sampling when the site hides rates', async () => {
    ops.getUserUploadRates.mockResolvedValue(upload({ 3: 5, 9: 2 }))
    ops.getUserConcurrencyStats.mockResolvedValue({ enabled: true, user: {
      1: user(1, 'Alice', 4), 2: user(2, 'Bob', 0, 2), 3: user(3, 'Cam', 0),
    } })
    const wrapper = await mountUserView()
    const names = () => wrapper.findAll('tbody tr').map(row => row.get('td div').text())
    try {
      await wrapper.get('th:last-child button').trigger('click')
      expect(names()).toEqual(['Cam', '#9', 'Alice', 'Bob'])
      appStore.showLiveUploadRate = false
      await vi.advanceTimersByTimeAsync(2500)
      expect(wrapper.findAll('th')).toHaveLength(2)
      expect(wrapper.get('th[aria-sort="descending"]').text()).toContain('admin.users.columns.concurrency')
      expect(wrapper.text()).not.toContain('requestThrottle.liveRate')
      expect(names()).toEqual(['Alice', 'Bob'])
      expect(ops.getUserUploadRates).toHaveBeenCalledTimes(1)
      expect(ops.getUserUploadRates.mock.lastCall?.[0].signal.aborted).toBe(true)
      await wrapper.setProps({ refreshToken: 1 })
      expect(ops.getUserConcurrencyStats).toHaveBeenLastCalledWith(false)

      appStore.showLiveUploadRate = true
      await vi.advanceTimersByTimeAsync(0)
      expect(names()).toEqual(['Cam', '#9', 'Alice', 'Bob'])
      expect(ops.getUserUploadRates).toHaveBeenCalledTimes(2)
    } finally {
      wrapper.unmount()
    }
  })
})
