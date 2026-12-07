# Architecture Decision Records

Mỗi ADR ghi một quyết định kiến trúc theo khuôn: **Context / Decision / Consequences / Alternatives considered**.

**Quy ước đánh số:** ADR được đánh số theo thứ tự được viết, không theo thứ tự chủ đề. `spec.md` §10 chỉ liệt kê các chủ đề dự kiến mà chưa gán số; số được cấp khi milestone tương ứng viết ADR đó.

## Mục lục

| # | Tiêu đề | Milestone |
|---|---|---|
| [0001](0001-monorepo.md) | Monorepo + Go workspace | M0 |
| [0002](0002-gateway-hybrid.md) | Gateway hybrid chi + grpc-gateway | M0 |
| [0003](0003-jwt-verify-at-service.md) | Verify JWT ở cả Gateway và service | M0 |
| [0004](0004-refresh-token-rotation.md) | Refresh token rotation + phát hiện dùng lại | M0 |
| [0005](0005-outbox-relay-headers.md) | Outbox relay trong process + cột `headers` | M1a |
| [0006](0006-kafka-client-retry-dlq.md) | Kafka client (franz-go) + retry in-process + DLQ | M1a |
| [0007](0007-ai-service-python-llm-port.md) | AI service bằng Python + cổng `LlmParser` | M1b |
| [0008](0008-presigned-upload-valet-key.md) | Upload CV bằng presigned URL (valet key) + MinIO | M1b |
| [0009](0009-cqrs-job-search-read-model.md) | CQRS cho tìm kiếm JD — read model OpenSearch + projector | M2a |
| [0010](0010-ai-matching.md) | Matching CV ↔ JD — embedding Gemini, Qdrant, điểm tính sẵn | M2b |
| [0011](0011-application-saga-orchestration.md) | Nộp đơn bằng Saga orchestration tự viết — worker quét bảng, lease, version guard | M3 |
| [0012](0012-notification-ws-ticket-email-outbox.md) | Notification — bản sao cục bộ, email outbox, WebSocket qua gateway bằng ticket | M4a |
| [0013](0013-telemetry-through-otel-collector.md) | Metrics và log đi qua OTel collector tới Prometheus và Loki | M4a |
| [0014](0014-account-deletion-choreography.md) | Xoá tài khoản bằng saga choreography — Auth chỉ theo dõi, mỗi service tự purge | M4b |
| [0015](0015-web-spa-vite.md) | Frontend Vite SPA gọi thẳng Gateway — token ở memory, WebSocket bằng ticket | M5 |

## Chủ đề dự kiến (chưa có số)

Các chủ đề trong `spec.md` §10, nhận số khi milestone tương ứng viết chúng:

- `grpc-for-sync`
- `outbox-pattern`
- `when-not-to-use-saga`
