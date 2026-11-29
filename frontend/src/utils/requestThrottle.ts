// The limit fields also identify the corresponding redeem bonus types.
export const uploadRateFields = ['request_upload_mbps', 'user_upload_mbps'] as const
export type UploadRateField = typeof uploadRateFields[number]
export const defaultUploadMbps = 2
export const maxUploadMbps = 2147483647

export function isValidUploadMbps(value: number): boolean {
  return Number.isInteger(value) && value >= 1 && value <= maxUploadMbps
}

export function isUploadRate(type: string): type is UploadRateField {
  return type === 'request_upload_mbps' || type === 'user_upload_mbps'
}
