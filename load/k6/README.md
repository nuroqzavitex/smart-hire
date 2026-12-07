# k6 load tests

Hai kịch bản k6 của M5 (spec M5 §6). Cả hai chạy bằng image `grafana/k6:0.57.0` trong mạng Compose `smarthire` và gọi gateway ở `http://gateway:8080`.

| Script | Nội dung | Threshold |
|---|---|---|
| `read-jobs.js` | `setup()` tạo 1 recruiter và 30 JD đã đăng, rồi chờ đến khi search tìm thấy cả 30. Sau đó 50 VU trong 1 phút gọi `GET /v1/jobs` ẩn danh, xoay vòng giữa các tổ hợp `q`/`location`/`level`. | `http_req_duration p(95)<150`, `http_req_failed<1%`, `checks>99%` (trong đó có check "served from the read model") |
| `submit-applications.js` | `setup()` tạo 100 candidate có CV đã `PARSED` và 30 JD mở. Sau đó `constant-arrival-rate` 100 req/s trong 30 s. Iteration `i` dùng candidate `i % 100` và job `floor(i / 100) % 30`, nên mỗi cặp chỉ xuất hiện một lần, và mỗi request có `Idempotency-Key` mới. `teardown()` lấy mẫu 10 candidate và chờ tối đa 120 s đến khi không còn đơn `PENDING`/`SCREENING`. | `http_req_failed<1%`, `http_req_duration{name:submit} p(95)<500`, `checks>99%`, `accepted>=2850` |

Các helper dùng chung nằm trong `lib/setup.js`: register/login, tạo và đăng JD, upload CV, chờ parse.

## Chạy

Stack phải đang chạy (`make up`).

```bash
make load          # áp docker-compose.load.yml cho gateway + candidate, chạy cả hai script, rồi khôi phục cấu hình
make load-read     # chỉ chạy read-jobs.js
make load-submit   # chỉ chạy submit-applications.js
```

- Khi không có override, `load-read` sẽ bị rate limit 100 req/phút mỗi IP, còn `load-submit` sẽ bị quota 50 đơn/ngày. Vì vậy nên dùng `make load`.
- `make load` khôi phục cấu hình thường kể cả khi threshold trượt. Lệnh trả exit code khác 0 nếu một trong hai script trượt.
- Summary của từng script được ghi vào `out/<script>.json` (`--summary-export`, gitignored).

## Ghi chú

- **Upload CV từ trong container:** URL presigned trỏ tới `127.0.0.1:9000`, địa chỉ mà container k6 không gọi tới được. `lib/setup.js` đổi host trong URL thành `minio:9000`, nhưng vẫn gửi header `Host: 127.0.0.1:9000` để chữ ký SigV4 còn khớp.
- **Thời hạn token:** access token sống 15 phút. Token được lấy trong `setup()`, và setup + 30 s chạy + teardown xong trong khoảng 1–3 phút.
- **Không gửi header `Origin`:** gateway chỉ chấp nhận `Origin` nằm trong allow-list ở các route cookie, nên k6 không gửi header này.
- **Không log thông tin nhạy cảm:** script không log token, mật khẩu hay email. Mỗi lần chạy tạo user mới với email `<tag>-...@load.smarthire.local`.
- Kết quả baseline và phân tích: `docs/perf/2026-12-07-k6-baseline.md`.
