import { onActivated, onBeforeUnmount, onDeactivated, onMounted, ref, shallowRef, watch, type ShallowRef } from 'vue'
import { useAppStore } from '@/stores/app'

// The key identifies the account or the visible rows. Null pauses polling.
export function useLiveUploadRates<K extends string | number, T>(
  getKey: () => K | null,
  load: (key: K, signal: AbortSignal) => Promise<T>,
): ShallowRef<T | null> {
  const appStore = useAppStore()
  const sample = shallowRef<T | null>(null)
  const active = ref(false)
  const visible = ref(false)
  // The endpoint's Retry-After applies across pages and visibility changes.
  let retryAt = 0

  function updateVisibility() {
    visible.value = !document.hidden
  }

  onMounted(() => {
    updateVisibility()
    document.addEventListener('visibilitychange', updateVisibility)
    active.value = true
  })
  onActivated(() => { active.value = true })
  onDeactivated(() => { active.value = false })
  onBeforeUnmount(() => {
    active.value = false
    document.removeEventListener('visibilitychange', updateVisibility)
  })

  watch(() => active.value && visible.value, foreground => {
    if (foreground) void appStore.fetchPublicSettings(true)
  })

  watch(() => active.value && visible.value && appStore.showLiveUploadRate ? getKey() : null, (key, _oldKey, onCleanup) => {
    sample.value = null
    if (key === null) return

    const controller = new AbortController()
    let inFlight = false

    async function refresh(activeKey: K) {
      if (inFlight || Date.now() < retryAt) return
      inFlight = true
      try {
        const latest = await load(activeKey, controller.signal)
        if (!controller.signal.aborted) sample.value = latest
      } catch (err) {
        if (controller.signal.aborted) return
        sample.value = null
        const response = err as { status?: number; retry_after_seconds?: number } | null
        const seconds = response?.retry_after_seconds
        if (response?.status === 429 && typeof seconds === 'number' && Number.isFinite(seconds) && seconds > 0) {
          retryAt = Date.now() + seconds * 1000
        }
      } finally {
        inFlight = false
      }
    }

    const timer = window.setInterval(() => { void refresh(key) }, 1000)
    onCleanup(() => {
      window.clearInterval(timer)
      controller.abort()
    })
    void refresh(key)
  }, { flush: 'sync' })

  return sample
}
