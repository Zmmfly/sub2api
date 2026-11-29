import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { defineComponent, h, KeepAlive, nextTick, reactive, ref, type Ref } from 'vue'
import { mount } from '@vue/test-utils'
import { useLiveUploadRates } from '../useLiveUploadRates'

const appStore = reactive({ showLiveUploadRate: true, fetchPublicSettings: vi.fn() })
vi.mock('@/stores/app', () => ({ useAppStore: () => appStore }))

function ratePanel(key: Ref<string | null>, load: (key: string, signal: AbortSignal) => Promise<number>) {
  return defineComponent({
    setup() {
      const sample = useLiveUploadRates(() => key.value, load)
      return () => h('span', sample.value ?? 'unknown')
    },
  })
}

describe('useLiveUploadRates', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    appStore.showLiveUploadRate = true
    appStore.fetchPublicSettings.mockReset()
    vi.spyOn(document, 'hidden', 'get').mockReturnValue(false)
  })
  afterEach(() => {
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it('samples immediately, skips overlapping requests and recovers from a failed poll', async () => {
    let finishFirst!: (rate: number) => void
    const load = vi.fn<(id: string, signal: AbortSignal) => Promise<number>>()
      .mockImplementationOnce(() => new Promise(resolve => { finishFirst = resolve }))
      .mockRejectedValueOnce(new Error('unavailable'))
      .mockResolvedValue(0)
    const wrapper = mount(ratePanel(ref('7'), load))
    expect(load).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(3000)
    expect(load).toHaveBeenCalledTimes(1)
    finishFirst(1.63)
    await vi.advanceTimersByTimeAsync(999)
    expect(wrapper.text()).toBe('1.63')
    await vi.advanceTimersByTimeAsync(1)
    expect(wrapper.text()).toBe('unknown')
    await vi.advanceTimersByTimeAsync(1000)
    expect(wrapper.text()).toBe('0')
    wrapper.unmount()
    await vi.advanceTimersByTimeAsync(1500)
    expect(load).toHaveBeenCalledTimes(3)
    expect(load.mock.lastCall![1].aborted).toBe(true)
  })

  it('honors a 429 Retry-After across page changes and resumes one-second polling', async () => {
    const key = ref<string | null>('1,2')
    const load = vi.fn<(id: string, signal: AbortSignal) => Promise<number>>()
      .mockResolvedValueOnce(2)
      .mockRejectedValueOnce({ status: 429, retry_after_seconds: 5 })
      .mockResolvedValue(0)
    const wrapper = mount(ratePanel(key, load))
    await vi.advanceTimersByTimeAsync(1000)
    expect(wrapper.text()).toBe('unknown')
    key.value = null
    key.value = '3,4'
    await vi.advanceTimersByTimeAsync(4999)
    expect(load).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(load.mock.lastCall![0]).toBe('3,4')
    expect(wrapper.text()).toBe('0')
    await vi.advanceTimersByTimeAsync(1000)
    expect(load).toHaveBeenCalledTimes(4)
    wrapper.unmount()
  })

  it('aborts the previous set of users and cannot write its late sample into the new page', async () => {
    const key = ref<string | null>('1,2')
    let finishOld!: (rate: number) => void
    const load = vi.fn<(id: string, signal: AbortSignal) => Promise<number>>()
      .mockImplementationOnce(() => new Promise(resolve => { finishOld = resolve }))
      .mockResolvedValue(3)
    const wrapper = mount(ratePanel(key, load))
    key.value = '3,4'
    expect(load.mock.calls[0][1].aborted).toBe(true)
    expect(load.mock.lastCall![0]).toBe('3,4')
    finishOld(99)
    await vi.advanceTimersByTimeAsync(1)
    expect(wrapper.text()).toBe('3')
    key.value = null
    await vi.advanceTimersByTimeAsync(2000)
    expect(wrapper.text()).toBe('unknown')
    expect(load).toHaveBeenCalledTimes(2)
    wrapper.unmount()
  })

  it('stops when the tab or cached view is hidden and refreshes immediately on return', async () => {
    const shown = ref(true)
    const load = vi.fn<(id: string, signal: AbortSignal) => Promise<number>>().mockResolvedValue(1)
    const panel = ratePanel(ref('7'), load)
    const wrapper = mount(defineComponent({
      setup: () => () => h(KeepAlive, null, { default: () => shown.value ? h(panel) : null }),
    }))
    expect(load).toHaveBeenCalledTimes(1)

    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true)
    document.dispatchEvent(new Event('visibilitychange'))
    expect(load.mock.lastCall![1].aborted).toBe(true)
    await vi.advanceTimersByTimeAsync(2200)
    expect(load).toHaveBeenCalledTimes(1)
    hidden.mockReturnValue(false)
    document.dispatchEvent(new Event('visibilitychange'))
    expect(load).toHaveBeenCalledTimes(2)

    shown.value = false
    await nextTick()
    expect(load.mock.lastCall![1].aborted).toBe(true)
    await vi.advanceTimersByTimeAsync(2200)
    expect(load).toHaveBeenCalledTimes(2)
    shown.value = true
    await nextTick()
    expect(load).toHaveBeenCalledTimes(3)
    wrapper.unmount()
  })

  it('picks up a site visibility change when returning to the tab without polling settings each second', async () => {
    appStore.showLiveUploadRate = false
    const load = vi.fn().mockResolvedValue(3)
    const wrapper = mount(ratePanel(ref('7'), load))
    await vi.advanceTimersByTimeAsync(2200)
    expect(appStore.fetchPublicSettings).toHaveBeenCalledTimes(1)
    expect(load).not.toHaveBeenCalled()
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true)
    document.dispatchEvent(new Event('visibilitychange'))
    await nextTick()
    appStore.fetchPublicSettings.mockImplementationOnce(() => { appStore.showLiveUploadRate = true })
    hidden.mockReturnValue(false)
    document.dispatchEvent(new Event('visibilitychange'))
    await vi.advanceTimersByTimeAsync(2200)
    expect(appStore.fetchPublicSettings).toHaveBeenCalledTimes(2)
    expect(appStore.fetchPublicSettings).toHaveBeenLastCalledWith(true)
    expect(load).toHaveBeenCalledTimes(3)
    wrapper.unmount()
  })
})
