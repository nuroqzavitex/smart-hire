# M5 — Web app tối giản + E2E (Playwright) + load test (k6)

Ngày: 2026-12-07 · Trạng thái: approved (user: "ok bạn làm luôn đi nhé, làm bằng subagent driven luôn nhé")

## 1. Mục đích

Backend M0–M4b đã đủ luồng nghiệp vụ nhưng chỉ chứng minh được qua `make smoke` (CLI). M5 thêm:

1. Một **web app mỏng** để quay video demo portfolio. Video phải cho thấy được các pattern backend: CV parse bất đồng bộ cập nhật realtime, điểm match, saga nộp đơn, thông báo qua WebSocket, xoá tài khoản.
2. **E2E Playwright** chạy các luồng đó qua giao diện thật trên stack Compose.
3. **Load test k6** đo các mục tiêu `spec.md` §14.1 và ghi kết quả trung thực.

Thành công: một người mở `http://localhost:3001` có thể đi hết luồng ứng viên và nhà tuyển dụng mà không cần curl; `make e2e` xanh; `make load` sinh báo cáo số liệu; CI có job `ci-web`.

## 2. Phạm vi

### Mục tiêu
- SPA tiếng Việt trong `web/`, chạy ở `http://localhost:3001` (origin này đã có trong `GATEWAY_CORS_ORIGINS` mặc định).
- Luồng ứng viên: đăng ký, đăng nhập, upload CV, xem trạng thái parse realtime, sửa dữ liệu parse, xem job gợi ý, tìm việc, nộp đơn, theo dõi đơn, thông báo, xoá tài khoản.
- Luồng nhà tuyển dụng: tạo, sửa, đăng và đóng JD; xem ứng viên gợi ý xếp hạng; xem đơn của một JD; đổi trạng thái đơn.
- Test unit/component bằng Vitest + Testing Library + MSW, coverage ≥ 60% (`spec.md` §17).
- Playwright E2E và `@axe-core/playwright` (không có lỗi a11y mức serious hoặc critical trên các trang chính).
- k6: kịch bản đọc (`GET /v1/jobs`) và kịch bản nộp đơn (`POST /v1/applications`), có threshold; kết quả ghi vào `docs/perf/`.
- CI `ci-web`: lint, typecheck, vitest + coverage, build, kiểm tra type API sinh ra không lệch.

### Không làm (đã chốt từ đầu, CLAUDE.md "frontend minimal")
- Không SSR/Next.js, không SEO, không JSON-LD.
- Không admin portal, không i18n (chỉ tiếng Việt), không dark mode, không Tiptap (mô tả JD là textarea text thuần).
- Không Kanban kéo thả (đổi trạng thái bằng nút/select), không chart, không PDF preview, không Sentry.
- Không chạy E2E/k6 trong CI: chúng cần cả stack, gồm OpenSearch, Qdrant, Redpanda và MinIO build từ source.
- Không sửa backend, trừ những thay đổi nhỏ mà UI thật sự cần (xem §7) và file Compose override cho load test.

### Anti-goals
- UI đẹp mà luồng giả: mọi màn hình phải gọi gateway thật, không dữ liệu mock trong build production.
- Token trong `localStorage`/`sessionStorage` hoặc URL.
- Sửa số liệu k6 hoặc nới threshold cho "xanh": target trượt thì ghi lại là trượt kèm phân tích.

## 3. Các cách đã cân nhắc

| Cách | Đánh đổi | Kết luận |
|---|---|---|
| **A. Vite + React SPA, gọi thẳng gateway `http://localhost:8080` (CORS + cookie)** | Đơn giản, build tĩnh, đúng cấu hình gateway đã thiết kế sẵn (CORS allow-credentials, origin `:3001`, check Origin ở cookie route và WS). Không SSR. | **Chọn** (user đồng ý React + Vite + TS) |
| B. Next.js 15 như `spec.md` §9.3 | SSR/SEO cho `/jobs`, nhưng thêm Node server, middleware, hydrate: nặng so với "frontend mỏng"; SEO vô nghĩa với demo local. | Loại |
| C. SPA sau nginx reverse-proxy `/v1` (same-origin) | Không cần CORS, nhưng mọi request tới gateway từ IP của nginx nên rate limit theo IP gộp mọi người dùng; muốn sửa phải cấu hình `GATEWAY_TRUSTED_PROXIES` với IP tĩnh trong mạng Compose (đổi network → phải `down`). | Loại |

Lệch so với `spec.md` §9.3/§12 được ghi trong **ADR 0015** (Vite SPA thay Next.js; bỏ SSR/i18n/dark mode/admin).

## 4. Kiến trúc web

### 4.1 Stack (quyết định của Claude, ghi rõ để user sửa được)
- Node 22+ (máy có Node 24), **pnpm 9**, TypeScript `strict`, Vite 6, React 19, React Router 7 (data router, chế độ SPA).
- TanStack Query v5 cho server state. Không Zustand: state UI để trong component; auth state đặt trong một React context.
- Tailwind CSS v4 (plugin Vite). Không shadcn: vài component tự viết (`Button`, `Input`, `Card`, `Badge`, `Toast`, `Dialog` dùng `<dialog>` native).
- API types: `contracts/openapi/gateway.yaml` là **Swagger 2.0**, nên script `pnpm gen:api` chạy `swagger2openapi`, rồi `openapi-typescript` → `web/src/api/schema.d.ts` (commit file này). Client là `openapi-fetch`. CI chạy lại gen và fail nếu có diff.
- Form: `zod` để validate, message tiếng Việt; không react-hook-form.
- Test: Vitest + jsdom + Testing Library + MSW 2; Playwright + `@axe-core/playwright`; ESLint flat config + Prettier.

### 4.2 Cấu trúc thư mục
```
web/
  package.json, pnpm-lock.yaml, vite.config.ts, tsconfig*.json, eslint.config.js, index.html
  Dockerfile, nginx.conf            # build tĩnh → nginx:alpine non-root, SPA fallback
  src/
    api/       schema.d.ts (gen), client.ts (openapi-fetch + auth middleware), errors.ts
    auth/      AuthProvider.tsx, session.ts (access token trong memory, refresh single-flight)
    realtime/  useRealtime.ts (ticket → WS, reconnect backoff, map event → invalidate)
    components/ (ui primitives, Layout, NavBar, NotificationBell, ScoreBadge, StatusBadge)
    pages/     public/, candidate/, recruiter/, auth/
    lib/       format.ts (ngày dd/MM/yyyy, lương), idempotency.ts
    test/      msw handlers, setup
  e2e/         playwright.config.ts, *.spec.ts, fixtures (PDF mẫu)
load/k6/       read-jobs.js, submit-applications.js, lib/
deploy/docker/docker-compose.load.yml   # nới rate limit + quota chỉ khi chạy load
docs/perf/                               # báo cáo k6
```

### 4.3 Kết nối backend
- `VITE_API_BASE_URL` (mặc định `http://localhost:8080`); URL WS lấy từ đó (`ws://localhost:8080/v1/ws`).
- Mọi `fetch` dùng `credentials: 'include'`. Vì `localhost:3001` và `localhost:8080` cùng site, cookie `SameSite=Strict` (`sh_rt` path `/v1/auth`) vẫn được gửi.
- **Dev:** `pnpm dev` chạy ở cổng 3001 (`strictPort`).
- **Compose:** service `web` (build `web/Dockerfile`) publish `127.0.0.1:3001:8080`; `make up` bật nó; `make web-up` chỉ build và chạy riêng `web`.
- **Phải mở bằng `http://localhost:3001`, không dùng `127.0.0.1`**, vì Origin allow-list là `http://localhost:3001`. Ghi điều này vào README.
- **Upload CV:** trình duyệt PUT thẳng lên URL presigned (`http://127.0.0.1:9000/...`). MinIO cho phép CORS mọi origin theo mặc định. Plan phải xác nhận điều này bằng E2E; nếu bị chặn thì đặt `MINIO_API_CORS_ALLOW_ORIGIN=http://localhost:3001` trong compose.

### 4.4 Auth ở frontend (`spec.md` §12.4, rút gọn)
- **Access token chỉ ở memory**, trong module `session.ts`.
- **Khi tải app:** gọi `POST /v1/auth/refresh` một lần để khôi phục phiên. Lỗi 401 nghĩa là khách (guest), không phải lỗi app.
- **Request gặp 401:** refresh theo kiểu single-flight (một promise dùng chung cho mọi request đang chờ), retry request đúng 1 lần. Refresh thất bại thì xoá session và chuyển tới `/login?next=<path>`.
- **Role và user id:** lấy từ claims của access token (decode payload, không verify, chỉ dùng cho UI) hoặc từ `GET /v1/me`. Guard route theo role; quyền thật vẫn do backend quyết định.
- **Logout:** gọi `POST /v1/auth/logout`, xoá session, rồi chuyển về `/`.

### 4.5 Realtime
`useRealtime` chỉ hoạt động khi đã đăng nhập:
- **Kết nối:** `POST /v1/ws/ticket` → `new WebSocket(ws_url + '?ticket=...')`.
- **Mất kết nối:** reconnect với backoff 1s → 2s → … tối đa 30s, mỗi lần lấy ticket mới. Đóng khi logout.
- **Message:** server gửi notification mới. Đọc format thật trong `services/notification` (hub) trước khi code.
- **Map message → hành động:**
  - Mọi message: invalidate `['notifications']` và tăng badge chuông.
  - Message liên quan CV (`cv.parsed`, `cv.parse_failed`): invalidate `['cvs']`, `['cv', id]`.
  - Message liên quan đơn: invalidate `['applications']`.
  - Hiện toast.
- **Fallback khi WS mất:** trang CV đang `PARSING` polling `GET /v1/cvs/{id}` mỗi 5s, tối đa 2 phút (`spec.md` §12.3a).

### 4.6 Màn hình

| Route | Ai | Nội dung | API |
|---|---|---|---|
| `/` | mọi người | Redirect tới `/jobs` | — |
| `/jobs` | mọi người | Tìm việc: `q`, `location`, `level`, `skills`; danh sách + "Tải thêm" (cursor); badge "chế độ dự phòng" khi `degraded` | `GET /v1/jobs` |
| `/jobs/:id` | mọi người | Chi tiết JD; ứng viên đã đăng nhập: nút "Ứng tuyển" mở dialog chọn CV đã `PARSED` | `GET /v1/jobs/{id}`, `GET /v1/cvs`, `POST /v1/applications` (`Idempotency-Key` = UUID sinh 1 lần mỗi lần mở dialog, giữ nguyên khi retry) |
| `/login`, `/register` | khách | Form; đăng ký chọn role candidate/recruiter; sau đăng ký tự đăng nhập | `/v1/auth/*` |
| `/me/cvs` | candidate | Upload (chọn/kéo thả file, chỉ PDF ≤ 5MB, thanh % progress qua XHR); danh sách CV với `StatusBadge` realtime | `POST /v1/cvs/upload-url`, PUT presigned, `POST /v1/cvs/{id}:complete`, `GET /v1/cvs` |
| `/me/cvs/:id` | candidate | Dữ liệu AI trích xuất (họ tên, kỹ năng, kinh nghiệm…), form sửa và lưu; nút "Phân tích lại" khi FAILED; bảng job gợi ý với `ScoreBadge` (≥75 xanh, 50–74 vàng, <50 xám) + kỹ năng khớp/thiếu | `GET/PATCH /v1/cvs/{id}…`, `:reparse`, `GET /v1/cvs/{id}/recommended-jobs` |
| `/me/applications` | candidate | Bảng đơn: JD, trạng thái, điểm. `NEEDS_MANUAL_REVIEW` hiện "Đơn đã được ghi nhận, nhà tuyển dụng sẽ xem trực tiếp"; `PENDING` hiện "Đang chấm điểm…" | `GET /v1/applications` |
| `/notifications` | đã đăng nhập | Danh sách, đánh dấu đã đọc | `GET /v1/notifications`, `:read` |
| `/settings` | candidate, recruiter | Profile ứng viên (tên, địa điểm…) nếu là candidate; **Xoá tài khoản** (nhập lại mật khẩu, xác nhận bằng dialog) → 202, thông báo "đang xoá dữ liệu", logout | `GET/PUT /v1/me/profile`, `DELETE /v1/me` |
| `/recruiter/jobs` | recruiter | JD của tôi (lọc trạng thái), tạo mới | `GET /v1/me/jobs` |
| `/recruiter/jobs/new`, `/recruiter/jobs/:id/edit` | recruiter | Form JD (tiêu đề, mô tả textarea, kỹ năng nhập dạng tag, địa điểm, level, lương); Lưu nháp, Đăng, Đóng | `POST/PATCH /v1/jobs`, `:publish`, `:close` |
| `/recruiter/jobs/:id` | recruiter | 2 tab: **Ứng viên gợi ý** (xếp hạng score, kỹ năng khớp/thiếu; ứng viên hiển thị bằng mã rút gọn vì backend không trả tên) và **Đơn ứng tuyển** (bảng: trạng thái, điểm, select trạng thái kế tiếp hợp lệ theo state machine trong `services/application/internal/domain`; lỗi thì toast + giữ trạng thái cũ) | `GET /v1/jobs/{id}/candidates`, `GET /v1/applications?job_id=`, `PATCH /v1/applications/{id}/status` |
| `*` | — | 404 | — |

- Mọi trạng thái async có đủ loading (skeleton), empty, error (nút "Thử lại") và success.
- Lỗi API hiển thị `error.message` theo envelope `{"error":{code,message,request_id}}`, kèm `request_id` nhỏ để debug.
- Layout responsive tối thiểu (≥ 360px); điều hướng bằng bàn phím, label cho mọi input.
- Thiết kế thị giác do subagent quyết định (dùng skill `frontend-design`): một bộ màu/typography nhất quán, không phải giao diện "template mặc định".

## 5. E2E (Playwright)

- `web/e2e`, chạy bằng `make e2e` (= `cd web && pnpm e2e`), `baseURL` `http://localhost:3001`. Yêu cầu stack đã chạy: `make infra-up obs-up up migrate`. Stack dùng fake LLM và fake embedder như smoke.
- Mỗi test tự tạo user với email ngẫu nhiên, không phụ thuộc seed. Login rate limit 10/phút/IP: các spec phải tiết kiệm số lần login (đăng ký xong tự đăng nhập; tái dùng `storageState` không được vì token ở memory, nên gom luồng vào ít test dài) và chạy `workers: 1`.
- Kịch bản bắt buộc:
  1. **Recruiter:** đăng ký → tạo JD → đăng → JD xuất hiện ở `/jobs` (chờ projector).
  2. **Candidate:** đăng ký → upload PDF mẫu → card chuyển `PARSED` **không reload trang** (WS) → sửa một kỹ năng và lưu → thấy job gợi ý có điểm.
  3. **Candidate:** ứng tuyển JD ở (1) → `/me/applications` hiện đơn, trạng thái thoát `PENDING` (`SCORED` hoặc `NEEDS_MANUAL_REVIEW`).
  4. **Recruiter:** thấy ứng viên gợi ý và đơn → đổi trạng thái sang bước kế tiếp → candidate thấy trạng thái mới và có thông báo (chuông tăng).
  5. **Candidate:** xoá tài khoản → bị logout; đăng nhập lại bị từ chối.
  6. **Khách:** chưa đăng nhập vào `/me/cvs` → bị chuyển `/login?next=...`.
- Kiểm tra a11y (axe) trên `/jobs`, `/login`, `/me/cvs`, `/recruiter/jobs`: không có vi phạm `serious`/`critical`.
- Timeout chờ async rộng (parse/match tới 60s), dùng `expect.poll`/`toBeVisible({timeout})`, không `waitForTimeout` cố định.

## 6. Load test (k6)

- Chạy bằng image `grafana/k6` trong mạng Compose `smarthire`, gọi `http://gateway:8080`. `make load` = bật override `deploy/docker/docker-compose.load.yml` (đặt `GATEWAY_RATE_LIMIT_USER_PER_MIN`, `GATEWAY_RATE_LIMIT_LOGIN_PER_MIN` và `CANDIDATE_DAILY_APPLICATION_QUOTA` rất lớn), recreate gateway và candidate, chạy 2 kịch bản, rồi khôi phục cấu hình thường.
- **Upload CV từ k6:** URL presigned trỏ `127.0.0.1:9000`, không truy cập được từ container. k6 đổi host trong URL thành `minio:9000` nhưng gửi header `Host: 127.0.0.1:9000` để chữ ký SigV4 vẫn hợp lệ.
- **`read-jobs.js`:** `setup()` tạo 1 recruiter và ~30 JD đã đăng, chờ chúng có trong read model. Sau đó 50 VU trong 1 phút gọi `GET /v1/jobs` với vài truy vấn khác nhau, ẩn danh.
  - Threshold: `http_req_duration{p(95)} < 150` (ms), `http_req_failed < 1%`.
- **`submit-applications.js`:** `setup()` tạo N candidate có CV đã `PARSED` và M JD mở sao cho N×M ≥ số request (ví dụ 100 × 30 cho 3000 request). Sau đó dùng executor `constant-arrival-rate` 100 req/s trong 30s, mỗi request một cặp (candidate, job) duy nhất và `Idempotency-Key` duy nhất.
  - Threshold: `http_req_failed < 1%`, số 202 đạt ≥ 95% số request dự kiến, `p(95) < 500ms` cho việc nhận 202.
  - Sau khi chạy, đo thêm thời gian để các saga đi hết, hoặc ghi lại số đơn còn `PENDING`.
- Kết quả xuất `--summary-export` JSON và báo cáo `docs/perf/2026-12-07-k6-baseline.md`, gồm:
  - máy chạy (laptop, Docker Desktop);
  - số p50/p95/p99, throughput;
  - target nào đạt, target nào trượt và vì sao;
  - lưu ý: số trên một laptop chạy ~25 container không đại diện cho production.

## 7. Thay đổi ngoài `web/`

- `deploy/docker/docker-compose.yml`: thêm service `web`.
- `deploy/docker/docker-compose.load.yml`: file mới (§6).
- `Makefile`: thêm `web-install`, `web-dev`, `web-test`, `web-lint`, `web-up`, `e2e`, `load`; `up` build cả `web`.
- `.github/workflows/ci-web.yml`: path filter `web/**` và `contracts/openapi/**`; pnpm cache.
- **Backend:** chỉ sửa nếu UI bị chặn thật sự (ví dụ thiếu field trong response). Mọi sửa đổi như vậy phải theo TDD, có test, và ghi `Ruling:` trong ledger. Không đổi contract theo kiểu breaking.
- **Docs:**
  - ADR 0015 `docs/adr/0015-web-spa-vite.md` (tiếng Việt như các ADR khác) và cập nhật `docs/adr/README.md`;
  - README: mục chạy web, E2E, load;
  - CLAUDE.md: thêm `web/`, các lệnh mới, M5 done;
  - `docs/perf/`.

## 8. Ràng buộc chung

- Không log/hiển thị PII không cần thiết. Không gửi PII ra dịch vụ ngoài: không analytics, không CDN font bên ngoài; font hệ thống hoặc font tự host.
- Không gọi API Anthropic hoặc Gemini thật trong test/E2E/load (stack dùng fake).
- `.env` và `deploy/docker/secrets/` không bao giờ commit.
- Conventional Commits, scope `web`, `e2e`, `load`, `deploy`, `docs`.
- Commit cục bộ giữ trailer `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`; không push nếu user chưa yêu cầu.
- Làm trên nhánh `feat/m5-web-e2e-load` trong checkout chính, không dùng worktree.

## 9. Để lại cho người thực hiện

- Format chính xác của message WS, query param của `ListApplications`, các field của parsed CV và job: đọc từ proto, `gateway.yaml` và code notification hub.
- Bố cục và màu sắc cụ thể.
- Số N, M và VU cụ thể của k6, miễn thoả §6.
