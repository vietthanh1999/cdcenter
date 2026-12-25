# [#41] Endpoint kiểm tra sự sống và sẵn sàng

## 1. Bối cảnh và vấn đề

Khi PostgreSQL mất kết nối, connector tự nối lại theo [#28](0028-postgres-reconnect.md). Bộ điều phối container chưa có cách phân biệt tiến trình đã chết với tiến trình đang chờ nguồn. Khởi động lại tiến trình trong trường hợp sau không giúp ích. [Issue #41](https://github.com/vietthanh1999/cdconnector/issues/41) yêu cầu tách hai tín hiệu này.

## 2. Mục tiêu và giải pháp

Package `internal/observability` cung cấp HTTP handler, server và nơi ghi trạng thái từng connector. `/livez` cho biết tiến trình còn phục vụ HTTP. `/readyz` cho biết các connector có thể truyền sự kiện hay không, kèm mã lỗi cố định.

## 3. User Stories

1. Là người vận hành, tôi muốn liveness vẫn tốt khi nguồn mất kết nối để tiến trình không bị khởi động lại vô ích.
2. Là người vận hành, tôi muốn biết connector nào bị chặn và vì sao mà không lộ thông tin đăng nhập.
3. Là người vận hành, tôi muốn connector JSON vẫn sẵn sàng khi registry gặp sự cố.

## 4. Hành vi mong đợi

- `GET /livez` luôn trả 200 khi server còn chạy, không phụ thuộc connector.
- `GET /readyz` trả 200 khi mọi connector sẵn sàng, ngược lại trả 503. Nội dung liệt kê từng connector và các thành phần lỗi.
- `GET /readyz/{connector}` trả trạng thái của riêng một connector. Tên chưa đăng ký trả 404.
- Thành phần mới đăng ký có mã `starting`. Tiến trình chưa đăng ký connector nào cũng chưa sẵn sàng.
- Khi bắt đầu tắt, mọi readiness trả 503 với mã `stopping` và không thể trở lại sẵn sàng.

Ví dụ, registry ngừng hoạt động khi tiến trình có `orders-json` và `orders-avro`. `/readyz/orders-json` trả 200. `/readyz/orders-avro` và `/readyz` trả 503 với mã `schema_unavailable`.

## 5. Quyết định thiết kế và kiến trúc

Mỗi connector đăng ký các thành phần cần cho nó. Connector JSON chỉ đăng ký `source`, connector Avro đăng ký thêm `registry`. Vì vậy sự cố registry không có đường ảnh hưởng tới connector JSON. Probe chỉ đọc trạng thái trong bộ nhớ, không gọi PostgreSQL hay registry.

Nơi ghi trạng thái chỉ nhận mã lỗi định sẵn, không nhận `error`, nên DSN không thể đi vào phản hồi. Package không import adapter. Thành phần khởi chạy connector sẽ chuyển lỗi của adapter thành mã. Server chỉ dùng `net/http`. Người gọi đánh dấu đang tắt trước, xả sự kiện, rồi mới hủy context của server. Thiết kế tuân theo [ADR 0006](../adr/0006-packages.md).

## 6. Phạm vi loại trừ

`cdc run` hiện chỉ kiểm tra cấu hình rồi thoát, nên chưa mở cổng HTTP và chưa thêm trường cấu hình. Việc nối vào vòng đời connector chờ runtime. Trình tự tắt êm thuộc [#30](https://github.com/vietthanh1999/cdconnector/issues/30). Metrics và trạng thái Kafka không thuộc thay đổi này.

## 7. Tiêu chí nghiệm thu

- [ ] Khi `RunEventStream` không kết nối được nguồn, readiness trả 503 với `source_unavailable`, liveness trả 200 và phản hồi không chứa DSN.
- [ ] Readiness trở lại 200 khi thành phần nguồn báo sẵn sàng, trả 503 khi đang tắt và giữ nguyên dù có báo cáo muộn.
- [ ] Khi registry lỗi, connector Avro trả 503, connector JSON và liveness trả 200.
- [ ] Server dừng khi context bị hủy và trả lỗi khi listener hỏng.
- [ ] Trong `cdc run`, readiness phục hồi sau khi PostgreSQL thật kết nối lại và chuyển sang lỗi khi nhận tín hiệu tắt. Tiêu chí này chờ runtime và #30.

## 8. Chiến lược kiểm thử

Kiểm thử gọi các endpoint qua HTTP. Tiêu chí đầu chạy `RunEventStream` thật với một cổng đóng. Tiêu chí thứ hai đổi trạng thái trực tiếp. Tiêu chí thứ ba dùng client registry thật với máy chủ giả trả 503 và 404. Tiêu chí thứ tư dùng listener cục bộ. Tiêu chí cuối chưa có cách kiểm thử. Chạy `make check`, `make docs-check` và `go test -race ./internal/observability`.

## 9. Rủi ro và khả năng tương thích

`/readyz` trả 503 nếu bất kỳ connector nào bị chặn. Người vận hành chạy chung JSON và Avro nên dùng đường dẫn theo connector khi cần tách biệt. Tên connector xuất hiện trong phản hồi, vì vậy chỉ nên mở cổng trong mạng nội bộ. Thay đổi chỉ thêm mã mới và không đổi hành vi CLI.
