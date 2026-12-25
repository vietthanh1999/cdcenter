# [#4] Kiểm tra ràng buộc cấu hình outbox

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #4](https://github.com/vietthanh1999/cdconnector/issues/4) · [PR #59](https://github.com/vietthanh1999/cdconnector/pull/59) · [Hướng dẫn](../configuration.md)

## 1. Bối cảnh và vấn đề

Một cấu hình đọc được vẫn có thể trỏ nhầm bảng hoặc định tuyến theo khóa của bảng nghiệp vụ.

## 2. Mục tiêu và giải pháp

Phát hiện lỗi cấu hình của toàn bộ connector trước khi mở kết nối.

## 3. User Stories

1. Là người vận hành, tôi muốn biết trường nào sai để sửa cấu hình mà không làm lộ thông tin đăng nhập.

## 4. Hành vi mong đợi

Mỗi connector có tên riêng, một bảng outbox dạng schema.table, các cột ánh xạ khác nhau và giới hạn dương. Định tuyến dựa trên aggregate, dùng acks=all và at_least_once.

## 5. Quyết định thiết kế và kiến trúc

Tách kiểm tra quy tắc khỏi nạp YAML để áp dụng được cho cả cấu hình tạo trong Go. Báo lỗi theo đường dẫn trường.

## 6. Phạm vi loại trừ

Không xác minh sự tồn tại của bảng, publication hay broker.

## 7. Tiêu chí nghiệm thu

- [x] Cấu hình mẫu và ánh xạ cột tùy chỉnh hợp lệ đều được chấp nhận.
- [x] Tên trùng, giới hạn sai, danh sách tables kiểu cũ hoặc chọn khóa chính để phân vùng đều bị từ chối.
- [x] Thiếu trường bắt buộc, bảng không có schema hoặc hai trường cùng một cột đều bị từ chối. Lỗi nêu đường dẫn trường và không chứa DSN.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/config ./cmd/cdc`. So sánh `TestValidateExample` với `TestValidateConnector`, `TestValidateConfig` và kiểm tra lỗi DSN sau khi thay biến.

`TestValidateConnector` thử từng trường và kiểm tra lỗi không lộ DSN.

## 9. Rủi ro và khả năng tương thích

Không chuyển đổi ngầm cấu hình đọc bảng nghiệp vụ. Người vận hành phải chỉ định bảng outbox và các cột tương ứng.
