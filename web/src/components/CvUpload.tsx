import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { api } from '@/api/client'
import { ApiError, errorMessage, unwrap } from '@/api/errors'
import { useToast } from '@/components/Toast'
import { Button } from '@/components/ui/Button'
import { ErrorState } from '@/components/ui/ErrorState'
import { putWithProgress, validateCvFile } from '@/lib/upload'

type Put = (url: string, file: File, onProgress: (pct: number) => void) => Promise<void>

export function CvUpload({ put = putWithProgress, onUploaded }: { put?: Put; onUploaded?: (cvId: string) => void }) {
  const qc = useQueryClient()
  const toast = useToast()
  const [file, setFile] = useState<File | null>(null)
  const [consent, setConsent] = useState(false)
  const [fileError, setFileError] = useState<string | null>(null)
  const [progress, setProgress] = useState<number | null>(null)

  const upload = useMutation({
    mutationFn: async (f: File) => {
      setProgress(0)
      const created = unwrap(
        await api.POST('/v1/cvs/upload-url', { body: { consent: true, file_name: f.name } }),
      )
      if (!created.cv_id || !created.upload_url) throw new Error('missing upload url')
      await put(created.upload_url, f, setProgress)
      unwrap(await api.POST('/v1/cvs/{id}:complete', { params: { path: { id: created.cv_id } }, body: {} }))
      return created.cv_id
    },
    onSuccess: async (cvId) => {
      await qc.invalidateQueries({ queryKey: ['cvs'] })
      toast.show('Đã tải CV lên, đang phân tích', 'success')
      setFile(null)
      setConsent(false)
      onUploaded?.(cvId)
    },
    onSettled: () => setProgress(null),
  })

  function pick(f: File | null) {
    setFile(null)
    upload.reset()
    if (!f) return setFileError(null)
    const err = validateCvFile(f)
    setFileError(err)
    if (!err) setFile(f)
  }

  const busy = upload.isPending
  return (
    <form
      className="space-y-3 rounded-lg border border-slate-200 bg-white p-4"
      onSubmit={(e) => {
        e.preventDefault()
        if (file && consent) upload.mutate(file)
      }}
    >
      <div className="space-y-1">
        <label htmlFor="cv-file" className="block text-sm font-medium text-slate-700">
          Chọn file CV (PDF, tối đa 5 MB)
        </label>
        <input
          id="cv-file"
          type="file"
          accept="application/pdf,.pdf"
          disabled={busy}
          onChange={(e) => pick(e.target.files?.[0] ?? null)}
          className="block text-sm"
        />
        {fileError && (
          <p role="alert" className="text-sm text-red-700">
            {fileError}
          </p>
        )}
      </div>
      <label className="flex items-start gap-2 text-sm text-slate-700">
        <input type="checkbox" checked={consent} onChange={(e) => setConsent(e.target.checked)} className="mt-1" />
        Tôi đồng ý cho SmartHire xử lý CV của tôi
      </label>
      {progress !== null && (
        <div className="space-y-1">
          <div className="h-2 overflow-hidden rounded bg-slate-100">
            <div className="h-full bg-indigo-600" style={{ width: `${progress}%` }} />
          </div>
          <p className="text-xs text-slate-600" aria-live="polite">
            Đang tải lên {progress}%
          </p>
        </div>
      )}
      {upload.isError && (
        <ErrorState
          message={errorMessage(upload.error)}
          requestId={upload.error instanceof ApiError ? upload.error.requestId : undefined}
        />
      )}
      <Button type="submit" disabled={!file || !consent || busy}>
        Tải lên
      </Button>
    </form>
  )
}
