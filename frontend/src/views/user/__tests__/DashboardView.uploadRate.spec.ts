import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, expect, it, vi } from 'vitest'
import { reactive } from 'vue'
import DashboardView from '../DashboardView.vue'

const { dashboardStats, uploadRate, getTrend, getModels, getUsage, getQuotas } = vi.hoisted(() => ({
  dashboardStats: vi.fn(), uploadRate: vi.fn(), getTrend: vi.fn(), getModels: vi.fn(), getUsage: vi.fn(), getQuotas: vi.fn(),
}))
vi.mock('@/api/usage', () => ({
  usageAPI: {
    getDashboardStats: dashboardStats,
    getDashboardUploadRate: uploadRate,
    getDashboardTrend: getTrend,
    getDashboardModels: getModels,
    getByDateRange: getUsage,
  },
}))
vi.mock('@/api/user', () => ({ getMyPlatformQuotas: getQuotas }))
vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({ user: { id: 17, balance: 5 }, isSimpleMode: false, refreshUser: async () => {} }),
}))
const appStore = reactive({ showLiveUploadRate: false, fetchPublicSettings: vi.fn() })
vi.mock('@/stores/app', () => ({ useAppStore: () => appStore }))

afterEach(() => {
  vi.useRealTimers()
  vi.clearAllMocks()
})

it('refreshes only the live metric, recovers after a failed read and stops on unmount', async () => {
  vi.useFakeTimers()
  appStore.showLiveUploadRate = false
  dashboardStats.mockResolvedValue({ rpm: 1, tpm: 10 })
  getTrend.mockResolvedValue({ trend: [] })
  getModels.mockResolvedValue({ models: [] })
  getUsage.mockResolvedValue({ items: [] })
  getQuotas.mockResolvedValue({ platform_quotas: [] })
  uploadRate.mockResolvedValueOnce(1.63).mockRejectedValueOnce({ status: 503 }).mockResolvedValue(0)

  const wrapper = mount(DashboardView, {
    global: { stubs: {
      AppLayout: { template: '<main><slot /></main>' },
      LoadingSpinner: true,
      UserDashboardStats: { props: ['uploadMbps', 'showUploadRate'], template: '<output v-if="showUploadRate">{{ uploadMbps ?? "unavailable" }}</output>' },
      UserDashboardCharts: true,
      UserDashboardRecentUsage: true,
      UserDashboardQuickActions: true,
    } },
  })
  try {
    await flushPromises()
    await vi.advanceTimersByTimeAsync(2000)
    expect(wrapper.find('output').exists()).toBe(false)
    expect(uploadRate).not.toHaveBeenCalled()
    appStore.showLiveUploadRate = true
    await flushPromises()
    expect(uploadRate).toHaveBeenCalledWith(expect.any(AbortSignal))
    expect(wrapper.get('output').text()).toBe('1.63')
    await vi.advanceTimersByTimeAsync(1000)
    expect(wrapper.get('output').text()).toBe('unavailable')
    await vi.advanceTimersByTimeAsync(1000)
    expect(wrapper.get('output').text()).toBe('0')
    for (const load of [dashboardStats, getTrend, getModels, getUsage, getQuotas]) {
      expect(load).toHaveBeenCalledTimes(1)
    }
    appStore.showLiveUploadRate = false
    await vi.advanceTimersByTimeAsync(1500)
    expect(wrapper.find('output').exists()).toBe(false)
    expect(uploadRate.mock.lastCall?.[0].aborted).toBe(true)
    expect(uploadRate).toHaveBeenCalledTimes(3)
    appStore.showLiveUploadRate = true
    await flushPromises()
    expect(wrapper.get('output').text()).toBe('0')
  } finally {
    wrapper.unmount()
  }
  await vi.advanceTimersByTimeAsync(2000)
  expect(uploadRate).toHaveBeenCalledTimes(4)
})
