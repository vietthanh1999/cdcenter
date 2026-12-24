# [#2] Kiểm tra cấu hình từ dòng lệnh

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #2](https://github.com/vietthanh1999/cdconnector/issues/2) · [PR #57](https://github.com/vietthanh1999/cdconnector/pull/57) · [Hướng dẫn](../development.md#validate-a-connector)

## 1. Bối cảnh và vấn đề

Người vận hành cần biết cách truyền tệp cấu hình và phát hiện lỗi cú pháp lệnh trong script triển khai.

## 2. Mục tiêu và giải pháp

Cung cấp lệnh run có trợ giúp và mã thoát nhất quán.

## 3. User Stories

1. Là người vận hành, tôi muốn dùng mã thoát để ngăn triển khai khi lệnh hoặc cấu hình không hợp lệ.

## 4. Hành vi mong đợi

Lệnh `cdc run --help` hiển thị ví dụ có --config. Lệnh run thiếu cờ bắt buộc hoặc lệnh con lạ trả mã khác 0. Với cấu hình hợp lệ, chương trình kiểm tra rồi thoát.

## 5. Quyết định thiết kế và kiến trúc

Cobra xử lý cờ và trợ giúp. Lỗi đi ngược về điểm vào để quyết định mã thoát.

## 6. Phạm vi loại trừ

Chưa chạy luồng CDC liên tục khi gọi run.

## 7. Tiêu chí nghiệm thu

- [x] Trợ giúp chỉ dẫn cách truyền đường dẫn cấu hình.
- [x] Thiếu --config hoặc gọi lệnh không tồn tại đều thất bại.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/cli ./cmd/cdc`. Đối chiếu `TestHelp` với `TestExitStatus` cho cả lệnh đúng và sai.

## 9. Rủi ro và khả năng tương thích

Tên run dễ khiến người dùng tưởng relay đã chạy. Khi hướng dẫn triển khai cần ghi rõ phạm vi kiểm tra ngoại tuyến.
