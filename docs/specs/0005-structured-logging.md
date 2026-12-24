# [#5] Ghi nhật ký có cấu trúc và bảo vệ thông tin kết nối

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #5](https://github.com/vietthanh1999/cdconnector/issues/5) · [PR #60](https://github.com/vietthanh1999/cdconnector/pull/60) · [Hướng dẫn](../development.md#validate-a-connector)

## 1. Bối cảnh và vấn đề

Nhiều connector chạy cùng ứng dụng khiến nhật ký văn bản khó lọc và dễ vô tình chứa thông tin nhạy cảm.

## 2. Mục tiêu và giải pháp

Ghi kết quả kiểm tra bằng JSON với trường ngữ cảnh ổn định.

## 3. User Stories

1. Là người trực vận hành, tôi muốn lọc log theo connector và thành phần để khoanh vùng lỗi mà không cần đọc DSN.

## 4. Hành vi mong đợi

Khi kiểm tra thành công, bản ghi nêu mức log, thành phần và tên connector. Nếu tệp có connector sai, không ghi nhận thành công từng phần.

## 5. Quyết định thiết kế và kiến trúc

Dùng `log/slog` và đích ghi được truyền vào. Chỉ chọn trường ngữ cảnh cần thiết, tránh ghi nguyên cấu hình hoặc payload.

## 6. Phạm vi loại trừ

Không thu thập log tập trung hay lưu dữ liệu sự kiện để gỡ lỗi.

## 7. Tiêu chí nghiệm thu

- [x] Bản ghi có level, component và tên connector.
- [x] Mật khẩu mẫu không xuất hiện trong đầu ra. Cấu hình lỗi không sinh log thành công gây hiểu nhầm.

## 8. Chiến lược kiểm thử

Chạy `go test ./cmd/cdc ./internal/app`. Kiểm tra `TestConnectorLogs` và `TestInvalidConfigDoesNotLogPartialSuccess` với đầu ra thu được.

## 9. Rủi ro và khả năng tương thích

Lỗi thư viện có thể chứa chuỗi kết nối. Cần duy trì kiểm thử che dữ liệu khi thêm đường báo lỗi mới.
