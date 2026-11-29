import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'

import RedeemView from '../RedeemView.vue'

const { listRedeemCodes, generateCodes, exportCodes, batchUpdateRedeemCodes, getAllGroups, showSuccess, showError, showInfo } =
  vi.hoisted(() => ({
    listRedeemCodes: vi.fn(),
    generateCodes: vi.fn(),
    exportCodes: vi.fn(),
    batchUpdateRedeemCodes: vi.fn(),
    getAllGroups: vi.fn(),
    showSuccess: vi.fn(),
    showError: vi.fn(),
    showInfo: vi.fn()
  }))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    redeem: {
      list: listRedeemCodes,
      generate: generateCodes,
      delete: vi.fn(),
      batchDelete: vi.fn(),
      batchUpdate: batchUpdateRedeemCodes,
      exportCodes
    },
    groups: {
      getAll: getAllGroups
    }
  }
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({
    showSuccess,
    showError,
    showInfo
  })
}))

vi.mock('@/composables/useClipboard', () => ({
  useClipboard: () => ({
    copyToClipboard: vi.fn()
  })
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({
      t: (key: string) => key
    })
  }
})

const DataTableStub = {
  props: ['columns', 'data'],
  template: `
    <table>
      <thead>
        <tr>
          <th v-for="column in columns" :key="column.key">
            <slot :name="'header-' + column.key" :column="column">{{ column.label }}</slot>
          </th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="row in data" :key="row.id">
          <td v-for="column in columns" :key="column.key">
            <slot :name="'cell-' + column.key" :row="row" :value="row[column.key]">
              {{ row[column.key] }}
            </slot>
          </td>
        </tr>
      </tbody>
    </table>
  `
}

const SelectStub = {
  props: ['modelValue', 'options'],
  emits: ['update:modelValue', 'change'],
  setup(props: { options: Array<{ value: unknown; label: string }> }, { emit }: { emit: (event: string, ...args: unknown[]) => void }) {
    const onChange = (event: Event) => {
      const raw = (event.target as HTMLSelectElement).value
      const option = props.options.find((item) => String(item.value ?? '') === raw)
      const value = option ? option.value : raw
      emit('update:modelValue', value)
      emit('change', value, option ?? null)
    }
    return { onChange }
  },
  template: `
    <select v-bind="$attrs" :value="modelValue ?? ''" @change="onChange">
      <option v-for="option in options" :key="String(option.value ?? '')" :value="option.value ?? ''">
        {{ option.label }}
      </option>
    </select>
  `
}

const mountRedeem = () => mount(RedeemView, {
  attachTo: document.body,
  global: {
    stubs: {
      AppLayout: { template: '<div><slot /></div>' },
      TablePageLayout: {
        template: '<div><slot name="filters" /><slot name="table" /><slot name="pagination" /></div>'
      },
      DataTable: DataTableStub,
      Pagination: true,
      ConfirmDialog: true,
      Select: SelectStub,
      GroupBadge: true,
      GroupOptionItem: true,
      Icon: true,
      Teleport: true
    }
  }
})

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

describe('admin RedeemView', () => {
  beforeEach(() => {
    localStorage.clear()
    document.body.innerHTML = ''

    listRedeemCodes.mockReset()
    generateCodes.mockReset()
    exportCodes.mockReset()
    batchUpdateRedeemCodes.mockReset()
    getAllGroups.mockReset()
    showSuccess.mockReset()
    showError.mockReset()
    showInfo.mockReset()

    listRedeemCodes.mockResolvedValue({
      items: [
        {
          id: 1,
          code: 'CODE-1',
          type: 'balance',
          value: 10,
          status: 'unused',
          used_by: null,
          used_at: null,
          created_at: '2026-01-01T00:00:00Z',
          expires_at: null
        },
        {
          id: 2,
          code: 'CODE-2',
          type: 'balance',
          value: 20,
          status: 'unused',
          used_by: null,
          used_at: null,
          created_at: '2026-01-01T00:00:00Z',
          expires_at: null
        }
      ],
      total: 2,
      page: 1,
      page_size: 20,
      pages: 1
    })
    batchUpdateRedeemCodes.mockResolvedValue({ updated: 1, message: 'ok' })
    getAllGroups.mockResolvedValue([])
  })

  it('submits only checked fields for selected redeem codes', async () => {
    const wrapper = mountRedeem()

    await flushPromises()
    await wrapper.findAll('[data-test="select-code"]')[0].setValue(true)
    await wrapper.get('[data-test="batch-update-open"]').trigger('click')
    await flushPromises()

    await wrapper.get('[data-test="batch-field-status"]').setValue(true)
    await wrapper.get('[data-test="batch-status-select"]').setValue('disabled')
    await wrapper.get('[data-test="batch-field-notes"]').setValue(true)
    await wrapper.get('[data-test="batch-notes-input"]').setValue('maintenance')
    await wrapper.get('[data-test="batch-update-form"]').trigger('submit')
    await flushPromises()

    expect(batchUpdateRedeemCodes).toHaveBeenCalledWith([1], {
      status: 'disabled',
      notes: 'maintenance'
    })
    expect(showSuccess).toHaveBeenCalledWith('admin.redeem.batchUpdateSuccess')
  })

  it.each(['request_upload_mbps', 'user_upload_mbps'])('generates, displays, filters and exports %s codes', async (type) => {
    const code = { id: 4, code: 'UPLOAD-7', type, value: 7, status: 'unused' }
    listRedeemCodes.mockResolvedValue({ items: [code], total: 1, page: 1, page_size: 20, pages: 1 })
    generateCodes.mockResolvedValue([code])
    const csv = new Blob([`code,type,value\nUPLOAD-7,${type},7.00`], { type: 'text/csv' })
    exportCodes.mockResolvedValue(csv)
    const createObjectURL = vi.fn(() => 'blob:upload-codes')
    vi.stubGlobal('URL', class extends URL {
      static createObjectURL = createObjectURL
      static revokeObjectURL = vi.fn()
    })
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {})

    const wrapper = mountRedeem()
    await flushPromises()
    expect(wrapper.get('tbody tr').text()).toContain(`requestThrottle.${type}`)
    expect(wrapper.get('tbody tr').text()).toContain('7 Mbps')
    const clickAction = async (name: string) => {
      const button = wrapper.findAll('button').find(button => button.text() === name)!
      await button.trigger('click')
      await flushPromises()
    }

    const filter = wrapper.get('select')
    expect(filter.get(`option[value="${type}"]`).text()).toBe(`requestThrottle.${type}`)
    await filter.setValue(type)
    await flushPromises()
    expect(listRedeemCodes.mock.lastCall?.[2].type).toBe(type)
    await clickAction('admin.redeem.exportCsv')
    expect(exportCodes).toHaveBeenCalledWith(expect.objectContaining({ type }))
    expect(createObjectURL).toHaveBeenCalledWith(csv)

    await clickAction('admin.redeem.generateCodes')
    const select = wrapper.get('form select')
    expect(select.get(`option[value="${type}"]`).text()).toBe(`requestThrottle.${type}`)
    await select.get(`option[value="${type}"]`).setValue()
    const form = wrapper.get('form')
    expect(form.text()).toContain('(Mbps)')
    const value = form.get('input[type="number"]')
    await value.setValue('1.5')
    await form.trigger('submit')
    expect(generateCodes).not.toHaveBeenCalled()
    expect(showError).toHaveBeenCalledWith('requestThrottle.invalid')
    await value.setValue('7')
    await form.trigger('submit')
    await flushPromises()
    expect(generateCodes).toHaveBeenCalledWith(1, type, 7, undefined, undefined, undefined)
    expect(wrapper.get('textarea').element.value).toBe(code.code)
  })
})
