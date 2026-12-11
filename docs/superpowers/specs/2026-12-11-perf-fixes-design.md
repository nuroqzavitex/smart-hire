# Sửa hai điểm nghẽn từ k6 baseline M5

Ngày: 2026-12-11 · Trạng thái: approved (user: "ok làm (1) trước đi, subagent driven luôn nhé")

## 1. Mục đích

Báo cáo `docs/perf/2026-12-07-k6-baseline.md` tìm ra hai điểm nghẽn backend thật. Mục tiêu là sửa cả hai, đo lại bằng chính các kịch bản k6 đó, và ghi số liệu trước/sau vào báo cáo.

1. **Job → OpenSearch.** `services/job/internal/adapter/opensearch/client.go` tạo client `opensearch-go` với transport mặc định của Go (`MaxIdleConnsPerHost = 2`).
   - Khoảng 3.700 req/s đọc làm hầu hết các search mở kết nối TCP mới. Cổng tạm bị dùng hết: 28.229/28.232 cổng nằm ở `TIME_WAIT`.
   - Lỗi kết nối làm circuit breaker mở, và 84% response phải chạy bằng Postgres dự phòng (`degraded: true`).
   - Threshold `checks` của `read-jobs` trượt (57,8%).
2. **Saga worker của application.** `internal/app/worker.go` chỉ có một goroutine chạy tuần tự từng bước của mỗi batch.
   - Thông lượng khoảng 56 saga/s, trong khi đơn tới 100/s. Đơn cuối phải chờ khoảng 23 s mới `SCREENED`.

Thành công khi:
- `make load` chạy lại thì `read-jobs` đạt mọi threshold, và gần như toàn bộ response không còn `degraded`.
- Thời gian rút hàng đợi saga sau pha nộp đơn giảm rõ rệt so với 23,6 s.
- Báo cáo có bảng trước/sau.

## 2. Phạm vi

### Làm
- **Job:**
  - Client OpenSearch có `http.Transport` riêng, giữ đủ kết nối nhàn rỗi mỗi host, cấu hình qua env `JOB_OPENSEARCH_MAX_IDLE_CONNS` (mặc định 128).
  - Áp dụng cho cả `job` (search) và `job-projector` vì cùng hàm `opensearch.New`.
  - Có test chứng minh kết nối được tái sử dụng.
- **Application:**
  - Saga worker chạy N vòng lặp song song, cấu hình qua env `APPLICATION_SAGA_WORKERS` (mặc định 4).
  - Mỗi vòng claim batch riêng. `FOR UPDATE SKIP LOCKED` và lease hiện có đã bảo đảm hai vòng không claim trùng một saga.
  - `Wake()` đánh thức tất cả các vòng.
  - Shutdown chờ mọi vòng kết thúc.
  - Kiểm tra pool Postgres đủ kết nối cho N vòng cộng gRPC handler và relay. Nếu `pgxpool` đang dùng mặc định thì ghi rõ con số trong ledger, và chỉ tăng khi cần.
- **Đo lại:**
  - Chạy `make load` trên stack đã build lại.
  - Cập nhật `docs/perf/2026-12-07-k6-baseline.md` thêm mục "Sau khi sửa (2026-12-11)": bảng trước/sau, phân tích, và trạng thái mới của các mục tiêu §14.1.
  - Đổi các dòng "known issue" trong README và CLAUDE.md cho khớp.

### Không làm
- Không đổi contract, migration, thuật toán saga, hay số bước saga.
- Không đổi threshold k6.
- Không scale bằng nhiều replica Compose.
- Không làm các mục tiêu §14.1 chưa đo (parse CV, matching 10k CV). Đó là việc khác.

### Anti-goals
- Nới timeout hoặc breaker để "xanh" thay vì sửa gốc.
- Tăng worker tới mức Postgres hoặc AI quá tải mà không đo.

## 3. Các cách đã cân nhắc

| Điểm nghẽn | Cách | Kết luận |
|---|---|---|
| OpenSearch | **Transport riêng, `MaxIdleConnsPerHost` lớn** | **Chọn.** Đúng nguyên nhân gốc, thay đổi nhỏ, test được bằng `httptest` đếm số kết nối mới. |
| OpenSearch | Bật `SO_REUSEADDR` hoặc nới dải cổng tạm của container | Loại. Chỉ chữa triệu chứng, và phụ thuộc vào kernel. |
| Saga | **N goroutine, mỗi cái claim batch riêng** | **Chọn.** Dùng lại đúng cơ chế SKIP LOCKED + lease đã thiết kế cho nhiều replica (ADR 0011). Bước trong một batch vẫn tuần tự nên không đụng tới giả định "cả batch chung một lease". |
| Saga | Chạy song song các bước trong một batch | Loại. Phải xem lại logic lease chung của batch, rủi ro cao hơn mà không lợi hơn. |
| Saga | Tăng `SAGA_BATCH` | Loại. Không tăng song song; batch lớn còn dễ làm lease hết hạn. |

## 4. Ràng buộc chung

Giữ nguyên các quy ước của repo:
- TDD;
- không log PII;
- config qua env có prefix service;
- Conventional Commits có scope;
- commit cục bộ kèm trailer `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`;
- không push nếu user chưa yêu cầu;
- làm trên nhánh `perf/opensearch-pool-saga-workers` trong checkout chính.

Ngoài ra:
- `make test`, `make lint` và các target coverage liên quan phải xanh.
- Stack Compose đang chạy; không `down -v`. Cổng 3000 bị một container khác chiếm, nên đừng chạy lại `make obs-up`.

## 5. Để lại cho người thực hiện

- Các giá trị transport khác (`MaxIdleConns`, `IdleConnTimeout`, timeout dial) theo mặc định hợp lý.
- Cách cấu trúc N vòng lặp trong `Worker`, miễn là giữ nguyên API `NewWorker`/`Run`/`Wake` hoặc mở rộng tương thích.
