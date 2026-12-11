# SmartHire

SmartHire là nền tảng tuyển dụng gồm ba mảng: phân tích CV bằng AI, so khớp CV với JD, và theo dõi đơn ứng tuyển. Dự án là một **portfolio Backend Go** viết theo kiến trúc microservice: 6 service Go cùng một service AI bằng Python, gọi nhau đồng bộ qua gRPC và trao đổi bất đồng bộ qua Kafka.

Dự án đặt trọng tâm vào chiều sâu của các pattern backend hơn là độ rộng tính năng:
- Transactional Outbox, idempotent consumer, DLQ
- Saga (orchestration và choreography)
- CQRS, circuit breaker, retry
- Tracing xuyên service (Go ↔ Kafka ↔ Python)
- Test với testcontainers, load test k6, chaos test

Đặc tả đầy đủ nằm ở [`spec.md`](spec.md).

## Tính năng

- **Ứng viên:**
  - Đăng ký, đăng nhập.
  - Tải CV (PDF) lên thẳng object storage bằng presigned URL. AI parse CV thành dữ liệu có cấu trúc, và ứng viên xem, sửa hoặc yêu cầu parse lại.
  - Nhận gợi ý JD phù hợp với CV.
  - Ứng tuyển, có giới hạn số đơn mỗi ngày.
  - Nhận thông báo realtime và email.
  - Tự xoá tài khoản cùng toàn bộ dữ liệu.
- **Nhà tuyển dụng:**
  - Tạo, đăng, đóng và xoá JD.
  - Xem danh sách ứng viên được AI chấm điểm và xếp hạng theo JD.
  - Chuyển trạng thái đơn theo state machine, có lịch sử thay đổi.
- **Tìm kiếm JD:** hỗ trợ tiếng Việt có dấu và không dấu, đồng nghĩa kỹ năng, facet. Khi search engine lỗi, hệ thống tự quay về tìm kiếm trên Postgres.
- **Admin:** xem bằng chứng xoá dữ liệu của một yêu cầu xoá tài khoản.

## Kiến trúc

```mermaid
flowchart LR
    User[Browser] -->|HTTP| WEB[Web App<br/>Vite + React SPA]
    User -->|REST + WebSocket| GW[API Gateway<br/>Go]
    User -->|PUT CV presigned| S3

    GW -->|gRPC| AUTH[Auth<br/>Go]
    GW -->|gRPC| JOB[Job<br/>Go]
    GW -->|gRPC| CAND[Candidate<br/>Go]
    GW -->|gRPC| APP[Application<br/>Go + Saga orchestrator]
    GW -->|WS proxy| NOTI[Notification<br/>Go]

    APP -->|gRPC| AI[AI Service<br/>Python]
    JOB -->|gRPC| AI
    CAND -->|gRPC| AI
    APP -->|gRPC| CAND
    CAND -->|gRPC| JOB

    AUTH --- PGA[(Postgres auth)]
    JOB --- PGJ[(Postgres job<br/>write model)]
    JOB --- OS[(OpenSearch<br/>read model)]
    CAND --- PGC[(Postgres candidate)]
    CAND --- S3[(MinIO / S3)]
    APP --- PGP[(Postgres application)]
    NOTI --- PGN[(Postgres notification)]
    AI --- QD[(Qdrant)]
    AI --- PGAI[(Postgres ai)]
    GW --- RD[(Redis)]

    AUTH -. events .-> K{{Kafka / Redpanda}}
    JOB -. events .-> K
    CAND -. events .-> K
    APP -. events .-> K
    AI -. events .-> K
    K -. events .-> NOTI
    K -. events .-> AI
    K -. events .-> APP
    K -. events .-> CAND
    K -. job.* .-> JOB
    K -. user.data_purged .-> AUTH
```

**Database:** mỗi service có database riêng, do một role Postgres quyền tối thiểu sở hữu. Các service không import code `internal/` của nhau; phần dùng chung nằm trong `pkg/`, còn code sinh từ proto nằm trong `gen/go/`.

**Cấu trúc service:** mỗi service Go theo kiến trúc hexagonal:
- `domain`: không phụ thuộc framework hay DB.
- `app`: use case, khai báo port.
- `adapter`: gRPC, Postgres, Kafka...
- `bootstrap`: dependency injection thủ công và graceful shutdown.

### Các luồng chính

- **Xác thực.**
  - Gateway verify JWT, rồi mỗi service verify lại bằng JWKS đã cache ([ADR 0003](docs/adr/0003-jwt-verify-at-service.md)).
  - Refresh token là chuỗi opaque, xoay vòng theo family. Nếu một token đã thu hồi bị dùng lại, cả family bị thu hồi ([ADR 0004](docs/adr/0004-refresh-token-rotation.md)).
  - Gateway viết bằng chi kết hợp grpc-gateway ([ADR 0002](docs/adr/0002-gateway-hybrid.md)), có rate limit theo user hoặc IP.
- **Sự kiện.**
  - Service ghi sự kiện vào bảng `outbox` trong cùng transaction với dữ liệu nghiệp vụ.
  - Một relay chạy trong process đẩy sự kiện sang Kafka, kèm trace context để trace nối tiếp qua Kafka ([ADR 0005](docs/adr/0005-outbox-relay-headers.md)).
  - Consumer là idempotent: chúng retry trong process rồi chuyển message vào `<topic>.dlq` ([ADR 0006](docs/adr/0006-kafka-client-retry-dlq.md)).
  - Schema sự kiện nằm ở [`contracts/events`](contracts/events).
- **Parse CV.**
  - Ứng viên upload PDF thẳng lên MinIO ([ADR 0008](docs/adr/0008-presigned-upload-valet-key.md)), sau đó Candidate phát `cv.uploaded`.
  - AI service tải file, trích văn bản và parse bằng LLM qua port `LlmParser`, rồi phát `cv.parsed` hoặc `cv.parse_failed` ([ADR 0007](docs/adr/0007-ai-service-python-llm-port.md)).
  - Mặc định dùng parser giả lập nên không cần API key.
- **Tìm kiếm JD (CQRS).**
  - `job-projector` consume `job.*` và ghi vào OpenSearch. External version cùng tombstone giúp event trùng, sai thứ tự hoặc đến muộn không làm hỏng read model.
  - API đọc OpenSearch qua circuit breaker. Khi OpenSearch lỗi, API quay về Postgres `tsvector` và trả `degraded: true`.
  - Có lệnh rebuild không gián đoạn và lệnh reconcile ([ADR 0009](docs/adr/0009-cqrs-job-search-read-model.md)).
- **Matching CV ↔ JD.**
  - AI tạo embedding qua port `Embedder` (Gemini, mặc định là bản fake) và lưu vector trong Qdrant.
  - Điểm match được tính sẵn khi CV hoặc JD thay đổi, rồi phát `match.completed` ([ADR 0010](docs/adr/0010-ai-matching.md)).
  - Mọi lời gọi AI qua gRPC đều có timeout và circuit breaker.
- **Nộp đơn (Saga orchestration).**
  - `POST /v1/applications` nhận header `Idempotency-Key` và trả 202.
  - Worker nhận saga bằng lease (`FOR UPDATE SKIP LOCKED`, nhiều vòng song song). Nó giữ quota ở Candidate rồi gọi AI chấm điểm.
  - Khi quá hạn hoặc JD bị đóng, worker bù trừ bằng cách trả lại quota.
  - Khi AI sập, đơn chuyển sang `NEEDS_MANUAL_REVIEW` thay vì bị kẹt ([ADR 0011](docs/adr/0011-application-saga-orchestration.md)).
- **Thông báo.**
  - Notification biến sự kiện thành thông báo trong app.
  - Thông báo được đẩy realtime qua WebSocket: Gateway cấp ticket dùng một lần rồi proxy kết nối.
  - Email gửi qua một email outbox có retry ([ADR 0012](docs/adr/0012-notification-ws-ticket-email-outbox.md)).
- **Xoá tài khoản (Saga choreography).**
  - `DELETE /v1/me` khoá tài khoản và thu hồi token. Gateway đưa user vào denylist nên access token cũ bị từ chối ngay.
  - Auth phát `user.deleted`. Năm service tự xoá hoặc ẩn danh dữ liệu của mình rồi xác nhận bằng `user.data_purged`.
  - Khi đủ 5 xác nhận, Auth xoá cứng tài khoản. Yêu cầu bị kẹt sẽ kích hoạt alert, kèm [runbook](docs/runbooks/account-deletion-stuck.md) ([ADR 0014](docs/adr/0014-account-deletion-choreography.md)).
- **Observability.**
  - Mọi service đẩy trace, metrics và log bằng OTLP qua OTel Collector sang Tempo, Prometheus và Loki ([ADR 0013](docs/adr/0013-telemetry-through-otel-collector.md)).
  - Grafana có dashboard tổng quan và 8 alert rule.

## Công nghệ

| Mảng | Công nghệ |
|---|---|
| Backend | Go, gRPC + grpc-gateway, chi, pgx + sqlc, golang-migrate, franz-go, sony/gobreaker |
| AI | Python 3.12 (uv), PyMuPDF, Anthropic SDK (tuỳ chọn), Gemini embedding (tuỳ chọn), Qdrant |
| Dữ liệu | PostgreSQL, Redis, Kafka (Redpanda), OpenSearch, MinIO |
| Frontend | Vite, React 19, TypeScript, React Router, TanStack Query, Tailwind, openapi-fetch |
| Observability | OpenTelemetry, Tempo, Prometheus, Loki, Grafana |
| Kiểm thử | testcontainers, Vitest + MSW, Playwright + axe, k6 |
| Hạ tầng | Docker Compose, buf, GitHub Actions |

## Cấu trúc repo

```
contracts/     proto (buf), OpenAPI của Gateway, JSON Schema của sự kiện Kafka
gen/go/        code sinh từ proto (commit sẵn, không sửa tay)
pkg/           thư viện dùng chung: apperr, authz, event, grpcx, kafka, outbox, idempotency, otel, ...
services/      auth, gateway, job, candidate, application, notification (Go), ai (Python)
web/           SPA và E2E Playwright
load/k6/       kịch bản load test
tools/cmd/     keygen, openapimerge, smoke, obscheck
deploy/docker/ Docker Compose, cấu hình Postgres, OTel, Prometheus, Grafana
docs/          ADR, runbook, báo cáo hiệu năng
```

Monorepo dùng Go workspace (`go.work`). Mỗi service Go là một module riêng.

## Chạy thử

Yêu cầu: Go 1.27, `make`, `curl`, Docker với Compose v2. Phát triển web cần thêm Node và pnpm. Trên Windows chạy từ Git Bash vì Makefile viết cho POSIX shell.

```bash
make bootstrap                  # cài buf, golangci-lint, migrate; sinh khoá JWT dev; tạo .env từ .env.example
make infra-up obs-up up migrate # hạ tầng, observability và toàn bộ service (kèm web)
make seed                       # tạo admin và user mẫu
make smoke                      # chạy luồng end-to-end qua Gateway và kiểm tra sự kiện trên Kafka
make down                       # dừng stack
```

`make bootstrap` cài tool vào `$(go env GOPATH)/bin`, nên thư mục này phải có trong `PATH`. Khoá JWT dev (`deploy/docker/secrets/jwt.pem`) và `.env` đều bị gitignore.

Mở **http://localhost:3001**. Phải dùng `localhost`, không dùng `127.0.0.1`, vì Gateway kiểm tra Origin. Tài khoản mẫu sau `make seed`:
- `candidate@smarthire.local` / `Password123!`
- `recruiter@smarthire.local` / `Password123!`
- admin: lấy từ `SEED_ADMIN_EMAIL` / `SEED_ADMIN_PASSWORD` trong `.env`

Luồng demo:
1. Candidate tải CV PDF lên rồi chờ thẻ CV chuyển sang `PARSED`. Thẻ tự cập nhật qua WebSocket.
2. Candidate xem JD gợi ý và ứng tuyển.
3. Recruiter đăng JD, xem ứng viên đã xếp hạng và đổi trạng thái đơn.
4. Chuông thông báo của candidate tăng theo.

**Dùng LLM thật:** mặc định `AI_LLM_PROVIDER=fake` (parser quy tắc, kết quả xác định). Để parse bằng Claude, đặt `AI_LLM_PROVIDER=anthropic` và `ANTHROPIC_API_KEY` trong `.env` rồi chạy `make up`.

**MinIO:** image chính thức đã bị gỡ khỏi Docker Hub, nên `make infra-up` build MinIO từ mã nguồn GitHub ở tag cố định. Lần đầu cần mạng và mất vài phút.

## Kiểm thử

```bash
make test        # unit test (không cần Docker)
make test-int    # integration test với testcontainers (cần Docker)
make lint        # buf lint + golangci-lint
make cover-auth cover-job cover-candidate cover-application cover-notification  # coverage domain + app >= 70%
make ai-test ai-test-int ai-cover    # service AI (Python)
make web-test web-lint               # Vitest (coverage >= 60%), ESLint + tsc
make e2e         # Playwright + axe trên stack đang chạy
make obs-check   # metrics, log và alert rule đã vào Prometheus/Loki (chạy sau smoke)
make chaos-ai    # tắt AI rồi nộp đơn: mọi đơn phải sang NEEDS_MANUAL_REVIEW và breaker phải mở
make load        # load test k6 (kịch bản đọc JD và nộp đơn)
```

**Kết quả load test** ([báo cáo](docs/perf/2026-12-07-k6-baseline.md)) đo trên một laptop chạy khoảng 25 container, nên không đại diện cho production:

| Kịch bản | Kết quả |
|---|---|
| Đọc `GET /v1/jobs` | p95 44 ms, khoảng 2 100 req/s, 100% response từ read model OpenSearch |
| Nộp đơn 100 req/s | p95 15 ms; cả 3 000 saga tới `SCREENED`, p95 0,4 s tính từ lúc nộp |

Hai tham số liên quan đến hiệu năng:
- `JOB_OPENSEARCH_MAX_IDLE_CONNS` (mặc định 128): kích thước pool kết nối tới OpenSearch.
- `APPLICATION_SAGA_WORKERS` (mặc định 4): số vòng worker saga chạy song song.

## URL local

Mọi cổng publish ra host đều bind vào `127.0.0.1`.

| Thành phần | URL |
|---|---|
| Web app | http://localhost:3001 |
| Gateway | http://localhost:8080 (`/healthz`, `/readyz`, `/v1/...`) |
| Grafana | http://localhost:3000 (dashboard "SmartHire — overview") |
| Prometheus / Loki / Tempo | http://localhost:9090 / :3100 / :3200 |
| Mailpit | http://localhost:8025 |
| Redpanda Console | http://127.0.0.1:8081 |
| Kafka (listener dev) | `127.0.0.1:19092` |
| MinIO S3 / Console | http://127.0.0.1:9000 / :9001 |
| OpenSearch | http://127.0.0.1:9200 |
| Qdrant | http://127.0.0.1:6333/dashboard |

Các service nội bộ (auth, job, candidate, application, notification, ai-api, job-projector) chỉ truy cập được trong mạng Compose.

Xem trace của một request: gọi `GET /v1/me`, rồi mở Grafana → Explore → Tempo và tìm theo service `gateway`.

## Tài liệu

- Đặc tả hệ thống: [`spec.md`](spec.md)
- Quyết định kiến trúc: [`docs/adr/`](docs/adr/README.md)
- Service: [auth](services/auth/README.md), [gateway](services/gateway/README.md), [job](services/job/README.md), [candidate](services/candidate/README.md), [application](services/application/README.md), [notification](services/notification/README.md), [ai](services/ai/README.md)
- OpenAPI của Gateway: [`contracts/openapi/gateway.yaml`](contracts/openapi/gateway.yaml)
- Runbook: [`docs/runbooks/`](docs/runbooks/)
- Báo cáo hiệu năng: [`docs/perf/`](docs/perf/)
