# [#21] Mã hóa JSON mặc định và chuyển headers riêng

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #21](https://github.com/vietthanh1999/cdconnector/issues/21) · [PR #83](https://github.com/vietthanh1999/cdconnector/pull/83) · [Hướng dẫn](../architecture.md#value-encoding)

## 1. Bối cảnh và vấn đề

Consumer cần đọc một hợp đồng sự kiện nhất quán mà không phải giải mã thêm chuỗi JSON hoặc phụ thuộc Schema Registry.

## 2. Mục tiêu và giải pháp

Chọn bộ mã hóa theo connector. Mặc định dùng JSON và tách Kafka headers khỏi giá trị.

## 3. User Stories

1. Là người tiêu thụ, tôi muốn đọc payload lồng nhau và phiên bản sự kiện trực tiếp từ JSON để xử lý đúng dữ liệu gốc.

## 4. Hành vi mong đợi

Giá trị gồm event_id, event_type, event_version, aggregate_type, aggregate_id, occurred_at và payload. Thời gian dùng UTC. Headers chuỗi được đưa vào Kafka headers.

## 5. Quyết định thiết kế và kiến trúc

Bộ mã hóa nhận sự kiện và topic đã định tuyến. Producer sở hữu khóa và headers. Đường JSON không khởi tạo client registry.

## 6. Phạm vi loại trừ

Không thêm ảnh dòng trước và sau thay đổi, thông tin kết nối hoặc tọa độ WAL vào envelope.

## 7. Tiêu chí nghiệm thu

- [x] Bỏ trống lựa chọn định dạng và đặt json cho cùng byte đầu ra. Định dạng lạ bị từ chối ngoại tuyến.
- [x] Số nguyên lớn, cấu trúc lồng nhau và phiên bản được bảo toàn. Headers không lẫn vào giá trị.
- [x] Đầu ra khớp mẫu chuẩn với thời điểm UTC và payload không bị mã hóa hai lần. Giá trị không chứa headers, thông tin kết nối hay tọa độ WAL.
- [x] Đường JSON khởi tạo và giao sự kiện khi chưa có registry nào chạy.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/encoding ./internal/config` để so sánh `TestJSONValue` và `TestConnectorFormat`. Dùng `make e2e-check` đọc headers qua consumer độc lập trước khi khởi động registry.

`TestJSONValue` so sánh từng byte với tệp mẫu. `TestOutboxDelivery` hoàn tất phần JSON trước khi khởi động registry.

## 9. Rủi ro và khả năng tương thích

Ép payload qua kiểu số thực có thể làm tròn số nguyên lớn. Giữ giá trị JSON gốc và đối chiếu mẫu chuẩn khi sửa encoder.
