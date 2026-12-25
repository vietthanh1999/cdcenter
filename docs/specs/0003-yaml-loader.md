# [#3] Đọc cấu hình YAML và biến môi trường

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #3](https://github.com/vietthanh1999/cdconnector/issues/3) · [PR #58](https://github.com/vietthanh1999/cdconnector/pull/58) · [Hướng dẫn](../development.md#validate-a-connector)

## 1. Bối cảnh và vấn đề

Thông tin kết nối thay đổi theo môi trường và có thể chứa ký tự mang nghĩa đặc biệt trong YAML.

## 2. Mục tiêu và giải pháp

Đọc một tài liệu YAML vào cấu hình có kiểu, thay giá trị biến môi trường mà vẫn bảo toàn cấu trúc đầu vào.

## 3. User Stories

1. Là người triển khai, tôi muốn truyền DSN qua biến môi trường để không phải lưu mật khẩu trong kho mã.

## 4. Hành vi mong đợi

Với POSTGRES_DSN hợp lệ, cấu hình mẫu nạp đúng nguồn, broker, producer và metrics. Tệp thiếu, YAML sai hoặc biến chưa đặt đều làm bước nạp thất bại.

## 5. Quyết định thiết kế và kiến trúc

Phân tích YAML trước khi thay biến trong giá trị vô hướng. Biến số và boolean để không có dấu nháy. Bộ đọc hiện hành còn kiểm tra tên trường sau khi thay biến.

## 6. Phạm vi loại trừ

Không kiểm tra kết nối thật hoặc tự tạo tài nguyên đích.

## 7. Tiêu chí nghiệm thu

- [x] Chuỗi DSN chứa dấu hai chấm, ký tự thăng và xuống dòng vẫn giữ nguyên giá trị.
- [x] Biến thiếu hoặc trường viết sai gây lỗi mà không in giá trị bí mật.
- [x] Cấu hình mẫu nạp đúng bảng outbox, broker và thiết lập producer.
- [x] Tệp thiếu, YAML sai cú pháp và biến chưa đặt trả về lỗi nêu rõ nguyên nhân.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/config`. Dùng `TestLoadExample` và `TestExpandValues` cho dữ liệu hợp lệ, `TestLoadErrors` và `TestRejectUnknownConfigFields` cho lỗi.

`TestLoadExample` đối chiếu từng trường. `TestLoadErrors` kiểm tra nội dung của từng lỗi.

## 9. Rủi ro và khả năng tương thích

Từ PR #87, tên trường thừa bị từ chối. Cần rà soát tệp cũ để tránh phụ thuộc vào hành vi bỏ qua lỗi chính tả.
