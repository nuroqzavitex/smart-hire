export const MAX_CV_BYTES = 5 * 1024 * 1024

/** Returns a Vietnamese error message, or null when the file may be uploaded. */
export function validateCvFile(f: File): string | null {
  const isPdf = f.type === 'application/pdf' || f.name.toLowerCase().endsWith('.pdf')
  if (!isPdf) return 'Chỉ chấp nhận file PDF'
  if (f.size > MAX_CV_BYTES) return 'File quá lớn, tối đa 5 MB'
  return null
}

/** PUTs the file to a presigned URL (no credentials) and reports progress as 0-100. */
export function putWithProgress(url: string, file: File, onProgress: (pct: number) => void): Promise<void> {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest()
    xhr.open('PUT', url)
    xhr.withCredentials = false
    xhr.setRequestHeader('Content-Type', 'application/pdf')
    xhr.upload.onprogress = (e) => {
      if (e.lengthComputable) onProgress(Math.round((e.loaded / e.total) * 100))
    }
    xhr.onload = () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        onProgress(100)
        resolve()
      } else {
        reject(new Error(`upload failed with status ${xhr.status}`))
      }
    }
    xhr.onerror = () => reject(new Error('upload network error'))
    xhr.send(file)
  })
}
