# [#20] Dùng định danh aggregate làm khóa Kafka

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #20](https://github.com/vietthanh1999/cdconnector/issues/20) · [PR #82](https://github.com/vietthanh1999/cdconnector/pull/82) · [Hướng dẫn](../configuration.md#record-keys)

## 1. Bối cảnh và vấn đề

Hai sự kiện của cùng đơn hàng có event ID khác nhau. Dùng event ID làm khóa có thể tách chúng sang các partition khác nhau.

## 2. Mục tiêu và giải pháp

Lấy nguyên byte UTF-8 của aggregate_id đã ánh xạ làm khóa, độc lập với định danh sự kiện.

## 3. User Stories

1. Là người xử lý đơn hàng, tôi muốn các sự kiện của đơn 1001 có cùng khóa trên cùng topic.

## 4. Hành vi mong đợi

Cột order_ref chứa 001001 tạo khóa sáu byte khác 1001. ID có nội dung được giữ cả khoảng trắng bao quanh. ID trống, toàn khoảng trắng hoặc sai UTF-8 gây lỗi.

## 5. Quyết định thiết kế và kiến trúc

Cấu hình partition_key trỏ tới trường logic aggregate_id. Bộ phân giải sao chép byte gốc trước khi mã hóa giá trị.

## 6. Phạm vi loại trừ

Không thay thế bằng event ID, ép kiểu số hay chọn thủ công số partition.

## 7. Tiêu chí nghiệm thu

- [x] Hai sự kiện khác ID của cùng một đơn hàng cho khóa giống nhau.
- [x] Cột nguồn tùy chỉnh bảo toàn byte khóa. ID không hợp lệ không được gửi.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/routing ./internal/sink/kafka` với `TestResolveKey` và `TestProducerPartitionKey`. Chạy `make postgres-check` để kiểm tra cột tùy chỉnh qua `TestReadEventsMappings`.

## 9. Rủi ro và khả năng tương thích

Chuẩn hóa Unicode, bỏ số 0 đầu hoặc thay đổi cách biểu diễn ID ở ứng dụng có thể tạo khóa mới. Hợp đồng ID phải ổn định từ nguồn.
