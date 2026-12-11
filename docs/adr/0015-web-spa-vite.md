# ADR 0015: Frontend là Vite SPA gọi thẳng Gateway — token ở memory, WebSocket bằng ticket

- Trạng thái: Chấp nhận (M5)
- Ngày: 2026-12-07

## Context

`spec.md` §9.3 yêu cầu Next.js. Nhưng phạm vi đã chốt là "chiều sâu hơn chiều rộng": frontend chỉ là lớp mỏng để demo các luồng backend (đăng ký, upload CV, tìm JD, nộp đơn, thông báo realtime, xoá tài khoản). Không có SSR, SEO, i18n, dark mode hay admin portal. Demo chạy local bằng Docker Compose, không triển khai công khai.

Gateway đã được thiết kế cho trình duyệt từ M0: CORS có `allow-credentials` với origin `http://localhost:3001`, cookie refresh `sh_rt` (`SameSite=Strict`, path `/v1/auth`), kiểm tra Origin ở các route cookie và WebSocket (ADR 0012).

## Decision

**Vite 6 + React 19 + TypeScript strict, build tĩnh, gọi thẳng Gateway `http://localhost:8080`.**

- **Stack:** React Router 7, TanStack Query 5, Tailwind 4, `openapi-fetch`. Type API sinh từ `contracts/openapi/gateway.yaml` (Swagger 2.0 → `swagger2openapi` → `openapi-typescript`, lệnh `pnpm gen:api`); CI (`ci-web.yml`) chạy lại và báo lỗi nếu file sinh ra lệch bản đã commit.
- **Kết nối:** mọi request dùng `credentials: 'include'`. `localhost:3001` và `localhost:8080` cùng site nên cookie `SameSite=Strict` vẫn được gửi.
- **Auth:** access token chỉ nằm trong **memory** (module `src/auth`), không có trong `localStorage`. Khi tải app, gọi `POST /v1/auth/refresh` một lần để khôi phục phiên bằng cookie; 401 nghĩa là khách. Request gặp 401 thì refresh **single-flight** (một promise dùng chung) rồi retry đúng một lần; refresh lỗi thì xoá phiên và chuyển tới `/login?next=`. Role lấy từ claims chỉ để chọn UI, quyền thật do backend quyết định (ADR 0003).
- **Realtime:** `POST /v1/ws/ticket` lấy ticket dùng một lần, rồi mở `WebSocket(.../v1/ws?ticket=...)`. Mất kết nối thì reconnect với backoff 1s → 30s, mỗi lần xin ticket mới. Message làm invalidate query tương ứng (notifications, CV, đơn) và hiện toast. Trang CV đang `PARSING` có polling dự phòng.
- **Phục vụ:** image `nginx-unprivileged` với CSP chặt và các security header, publish `127.0.0.1:3001`. Phải mở bằng `http://localhost:3001`.
- **Kiểm thử:** Vitest + MSW (ngưỡng coverage 60%); E2E Playwright + axe (`make e2e`, cần stack đang chạy, không chạy trong CI); load test k6 (`make load`, [báo cáo](../perf/2026-12-07-k6-baseline.md)).

## Consequences

- Giữ nguyên cấu hình CORS/cookie của Gateway, không thêm Node server, và rate limit vẫn theo IP của từng client thật.
- Không có SSR/SEO: trang `/jobs` chỉ render sau khi JS chạy. Chấp nhận được vì đây là demo local.
- **Phải dùng `localhost`, không dùng `127.0.0.1`**: Origin allow-list của Gateway chỉ có `http://localhost:3001`; mở bằng IP thì CORS và kiểm tra Origin từ chối.
- Token ở memory nên tải lại trang luôn tốn một lần refresh, và mỗi tab giữ phiên riêng. Đổi lại, XSS không đọc được refresh token (cookie `HttpOnly`) và không có token dài hạn nào trong storage.
- Upload CV: trình duyệt PUT thẳng lên URL presigned của MinIO (`127.0.0.1:9000`), nên phụ thuộc CORS của MinIO (đã được E2E xác nhận).
- Frontend là ràng buộc mới cho hợp đồng API: đổi proto mà không chạy `make web-gen` sẽ làm CI web đỏ.
- Load test trên laptop (~25 container) cho thấy một lỗi backend đã có sẵn, ghi ở báo cáo và để xử lý sau: OpenSearch client của Job dùng transport mặc định của Go (2 kết nối idle mỗi host) nên cạn cổng (TIME_WAIT), breaker mở và search rơi về Postgres. Đã sửa ngày 2026-12-11 (transport riêng có pool, `JOB_OPENSEARCH_MAX_IDLE_CONNS`), xem ADR 0009 và báo cáo perf.

## Alternatives considered

- **Next.js 15 như `spec.md` §9.3.** Cho SSR/SEO ở `/jobs`, nhưng thêm Node server, middleware và hydrate: nặng so với một frontend mỏng, và SEO vô nghĩa với demo local. Loại.
- **SPA sau nginx reverse-proxy `/v1` (cùng origin).** Không cần CORS, nhưng mọi request tới Gateway đều đến từ IP của nginx, nên rate limit theo IP gộp tất cả người dùng; muốn sửa phải đặt `GATEWAY_TRUSTED_PROXIES` với IP tĩnh trong mạng Compose. Loại.
