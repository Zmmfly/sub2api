import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, mount } from '@vue/test-utils'
import { nextTick } from 'vue'
import HelpTooltip from '@/components/common/HelpTooltip.vue'

enableAutoUnmount(afterEach)

function getTooltipElement(): HTMLDivElement {
  const tooltip = document.body.querySelector('[role="tooltip"]')
  if (!(tooltip instanceof HTMLDivElement)) {
    throw new Error('tooltip element not found')
  }
  return tooltip
}

const initialViewport = {
  width: window.innerWidth,
  height: window.innerHeight,
  scrollX: window.scrollX,
  scrollY: window.scrollY,
}

function setViewport(width: number, height: number) {
  Object.defineProperty(window, 'innerWidth', { configurable: true, value: width })
  Object.defineProperty(window, 'innerHeight', { configurable: true, value: height })
}

function mockRect(element: HTMLElement, rect: { top: number; bottom: number; left: number; width: number; height: number }) {
  element.getBoundingClientRect = () => ({
    ...rect,
    right: rect.left + rect.width,
    x: rect.left,
    y: rect.top,
    toJSON: () => ({}),
  }) as DOMRect
}

function getTooltipContentElement(tooltip: HTMLElement): HTMLElement {
  const content = tooltip.querySelector<HTMLElement>('.tooltip-content')
  if (!content) throw new Error('tooltip content element not found')
  return content
}

const TOOLTIP_CHROME_HEIGHT = 24

function mockTooltipSize(tooltip: HTMLElement, width: number, height: number) {
  const content = getTooltipContentElement(tooltip)
  Object.defineProperty(tooltip, 'offsetWidth', { configurable: true, value: width })
  Object.defineProperty(tooltip, 'offsetHeight', { configurable: true, value: height + TOOLTIP_CHROME_HEIGHT })
  Object.defineProperty(content, 'offsetHeight', { configurable: true, value: height })
  Object.defineProperty(content, 'scrollHeight', { configurable: true, value: height })
}

describe('HelpTooltip', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    document.body.innerHTML = ''
    setViewport(initialViewport.width, initialViewport.height)
    Object.defineProperty(window, 'scrollX', { configurable: true, value: initialViewport.scrollX })
    Object.defineProperty(window, 'scrollY', { configurable: true, value: initialViewport.scrollY })
  })

  it('keeps the existing hover interaction by default', async () => {
    const wrapper = mount(HelpTooltip, {
      attachTo: document.body,
      props: {
        content: 'hover details',
      },
    })

    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()

    expect(tooltip.style.display).toBe('none')

    await trigger.trigger('mouseenter')
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')

    await trigger.trigger('mouseleave')
    await nextTick()
    expect(tooltip.style.display).toBe('none')
  })

  it('opens on keyboard focus, describes the trigger and stays open on mouse leave until focus leaves', async () => {
    const wrapper = mount(HelpTooltip, {
      attachTo: document.body,
      attrs: { tabindex: 0 },
      props: { content: 'keyboard details' },
    })
    const trigger = wrapper.get('.group')
    const element = trigger.element as HTMLElement
    const tooltip = getTooltipElement()

    element.focus()
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')
    expect(trigger.attributes('aria-describedby')).toBe(tooltip.id)
    expect(tooltip.id).not.toBe('')

    await trigger.trigger('mouseenter')
    await trigger.trigger('mouseleave')
    expect(tooltip.style.display).not.toBe('none')

    element.blur()
    await nextTick()
    expect(tooltip.style.display).toBe('none')
    expect(trigger.attributes('aria-describedby')).toBeUndefined()
  })

  it('keeps hovered details open when focus leaves and supports Escape dismissal', async () => {
    const wrapper = mount(HelpTooltip, {
      attachTo: document.body,
      attrs: { tabindex: 0 },
      props: { content: 'hover and focus details' },
    })
    const trigger = wrapper.get('.group')
    const element = trigger.element as HTMLElement
    const tooltip = getTooltipElement()

    await trigger.trigger('mouseenter')
    element.focus()
    element.blur()
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')
    await trigger.trigger('mouseleave')
    expect(tooltip.style.display).toBe('none')

    element.focus()
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')
    document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }))
    await nextTick()
    expect(tooltip.style.display).toBe('none')
  })

  it('does not change click-only tooltips into focus or hover tooltips', async () => {
    const wrapper = mount(HelpTooltip, {
      attachTo: document.body,
      attrs: { tabindex: 0 },
      props: { content: 'click-only details', trigger: 'click' },
    })
    const trigger = wrapper.get('.group')
    const element = trigger.element as HTMLElement
    const tooltip = getTooltipElement()

    element.focus()
    await nextTick()
    await trigger.trigger('mouseenter')
    expect(tooltip.style.display).toBe('none')
    await trigger.trigger('click')
    expect(tooltip.style.display).not.toBe('none')
    document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }))
    await nextTick()
    expect(tooltip.style.display).toBe('none')
  })

  it('keeps a hover tooltip open while the pointer moves between the trigger and the tooltip', async () => {
    const wrapper = mount(HelpTooltip, {
      attachTo: document.body,
      props: {
        content: 'copyable details',
      },
    })

    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()

    await trigger.trigger('mouseenter')
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')

    await trigger.trigger('mouseleave', { relatedTarget: tooltip })
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')

    tooltip.dispatchEvent(new MouseEvent('mouseleave', { relatedTarget: trigger.element }))
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')

    tooltip.dispatchEvent(new MouseEvent('mouseleave', { relatedTarget: null }))
    await nextTick()
    expect(tooltip.style.display).toBe('none')
  })

  it('keeps the hover bridge and arrow outside the scrollable content', async () => {
    const wrapper = mount(HelpTooltip, { attachTo: document.body, props: { content: 'short details' } })
    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()
    const content = getTooltipContentElement(tooltip)

    await trigger.trigger('mouseenter')
    await nextTick()

    expect(tooltip.classList.contains('overflow-y-auto')).toBe(false)
    expect(tooltip.classList.contains('before:top-full')).toBe(true)
    expect(content.parentElement).toBe(tooltip)
    expect(content.classList.contains('overflow-y-auto')).toBe(true)
    const arrow = tooltip.querySelector('.-bottom-1')
    expect(arrow?.parentElement).toBe(tooltip)
    expect(arrow?.parentElement).not.toBe(content)
  })

  it('uses viewport coordinates after scrolling and clamps the tooltip horizontally', async () => {
    setViewport(390, 844)
    Object.defineProperty(window, 'scrollX', { configurable: true, value: 40 })
    Object.defineProperty(window, 'scrollY', { configurable: true, value: 2000 })
    const wrapper = mount(HelpTooltip, { attachTo: document.body, props: { content: 'clamped details' } })
    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()
    mockRect(trigger.element, { top: 300, bottom: 320, left: 20, width: 20, height: 20 })
    mockTooltipSize(tooltip, 320, 200)

    await trigger.trigger('mouseenter')
    await nextTick()

    expect(tooltip.style.top).toBe('292px')
    expect(tooltip.style.left).toBe('168px')
    expect(getTooltipContentElement(tooltip).style.maxHeight).toBe(`${284 - TOOLTIP_CHROME_HEIGHT}px`)
    expect(tooltip.classList.contains('-translate-y-full')).toBe(true)
  })

  it('flips below the trigger when the tooltip does not fit above', async () => {
    setViewport(390, 600)
    const wrapper = mount(HelpTooltip, { attachTo: document.body, props: { content: 'flipped details' } })
    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()
    mockRect(trigger.element, { top: 100, bottom: 120, left: 185, width: 20, height: 20 })
    mockTooltipSize(tooltip, 200, 300)

    await trigger.trigger('mouseenter')
    await nextTick()

    expect(tooltip.style.top).toBe('128px')
    expect(tooltip.style.left).toBe('195px')
    expect(getTooltipContentElement(tooltip).style.maxHeight).toBe(`${464 - TOOLTIP_CHROME_HEIGHT}px`)
    expect(tooltip.classList.contains('-translate-y-full')).toBe(false)
    expect(tooltip.querySelector('.-top-1')).not.toBeNull()
  })

  it('keeps the tooltip in a narrow viewport and aligns the arrow with the trigger', async () => {
    setViewport(390, 600)
    vi.spyOn(Element.prototype, 'clientWidth', 'get').mockReturnValue(375)
    const wrapper = mount(HelpTooltip, { attachTo: document.body, props: { content: 'edge details' } })
    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()
    mockRect(trigger.element, { top: 40, bottom: 56, left: 343, width: 16, height: 16 })
    mockTooltipSize(tooltip, 256, 80)

    await trigger.trigger('mouseenter')
    await nextTick()

    expect(tooltip.style.left).toBe('239px')
    expect(tooltip.style.top).toBe('64px')
    expect(tooltip.querySelector<HTMLElement>('.-top-1')?.style.left).toBe('240px')
  })

  it('limits readable height to the larger available side when neither side fits', async () => {
    setViewport(390, 600)
    const wrapper = mount(HelpTooltip, { attachTo: document.body, props: { content: 'scrollable details' } })
    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()
    mockRect(trigger.element, { top: 300, bottom: 320, left: 185, width: 20, height: 20 })
    mockTooltipSize(tooltip, 200, 500)

    await trigger.trigger('mouseenter')
    await nextTick()

    expect(tooltip.style.top).toBe('292px')
    expect(getTooltipContentElement(tooltip).style.maxHeight).toBe(`${284 - TOOLTIP_CHROME_HEIGHT}px`)
    expect(tooltip.classList.contains('overflow-y-auto')).toBe(false)
    expect(getTooltipContentElement(tooltip).classList.contains('overflow-y-auto')).toBe(true)
    expect(tooltip.classList.contains('-translate-y-full')).toBe(true)
  })

  it('supports click-to-toggle details and closes on outside click', async () => {
    const wrapper = mount(HelpTooltip, {
      attachTo: document.body,
      props: {
        content: 'click details',
        trigger: 'click',
      },
    })

    const trigger = wrapper.get('.group')
    const tooltip = getTooltipElement()

    expect(tooltip.style.display).toBe('none')

    await trigger.trigger('click')
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')
    expect(tooltip.textContent).toContain('click details')

    const closeButton = tooltip.querySelector('button[aria-label="Close"]')
    if (!(closeButton instanceof HTMLButtonElement)) {
      throw new Error('close button not found')
    }
    closeButton.click()
    await nextTick()
    expect(tooltip.style.display).toBe('none')

    await trigger.trigger('click')
    await nextTick()
    expect(tooltip.style.display).not.toBe('none')

    document.body.dispatchEvent(new MouseEvent('click', { bubbles: true }))
    await nextTick()
    expect(tooltip.style.display).toBe('none')
  })

  it.each([
    { scrollX: 120, scrollY: 0 },
    { scrollX: 0, scrollY: 240 },
    { scrollX: 120, scrollY: 240 },
  ])('uses viewport coordinates when opening with scroll ($scrollX, $scrollY)', async ({ scrollX, scrollY }) => {
    vi.stubGlobal('scrollX', scrollX)
    vi.stubGlobal('scrollY', scrollY)
    const wrapper = mount(HelpTooltip, {
      attachTo: document.body,
      props: { content: 'positioned details' },
    })
    const trigger = wrapper.get('.group')
    vi.spyOn(trigger.element, 'getBoundingClientRect').mockReturnValue(new DOMRect(80, 160, 24, 24))

    await trigger.trigger('mouseenter')
    await nextTick()

    const tooltip = getTooltipElement()
    expect(tooltip.style.display).not.toBe('none')
    expect(tooltip.classList.contains('fixed')).toBe(true)
    expect(tooltip.style.left).toBe('92px')
    expect(tooltip.style.top).toBe('152px')
  })

  it.each(['window scroll', 'nested scroll', 'resize'] as const)(
    'recalculates viewport coordinates for an open tooltip on %s',
    async (change) => {
      const container = document.createElement('div')
      document.body.appendChild(container)
      const wrapper = mount(HelpTooltip, {
        attachTo: container,
        props: { content: 'moving details', trigger: 'click' },
      })
      const trigger = wrapper.get('.group')
      const getBoundingClientRect = vi.spyOn(trigger.element, 'getBoundingClientRect')
        .mockReturnValue(new DOMRect(80, 160, 24, 24))

      await trigger.trigger('click')
      await nextTick()

      const tooltip = getTooltipElement()
      expect(tooltip.style.left).toBe('92px')
      expect(tooltip.style.top).toBe('152px')

      vi.stubGlobal('scrollX', 120)
      vi.stubGlobal('scrollY', 240)
      getBoundingClientRect.mockReturnValue(new DOMRect(40, 100, 32, 24))

      if (change === 'nested scroll') {
        container.dispatchEvent(new Event('scroll', { bubbles: false }))
      } else {
        window.dispatchEvent(new Event(change === 'resize' ? 'resize' : 'scroll'))
      }
      await nextTick()

      expect(tooltip.style.display).not.toBe('none')
      expect(getBoundingClientRect).toHaveBeenCalledTimes(2)
      expect(tooltip.style.left).toBe('56px')
      expect(tooltip.style.top).toBe('92px')
    },
  )
})
