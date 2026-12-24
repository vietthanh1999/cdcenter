# [#13] Ánh xạ cột outbox từ metadata của relation

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #13](https://github.com/vietthanh1999/cdconnector/issues/13) · [PR #73](https://github.com/vietthanh1999/cdconnector/pull/73) · [Hướng dẫn](../architecture.md#outbox-column-mapping)

## 1. Bối cảnh và vấn đề

Vị trí vật lý của cột có thể thay đổi sau khi sửa bảng. Dùng chỉ số cố định có thể gán nhầm ID hoặc payload.

## 2. Mục tiêu và giải pháp

Tạo ánh xạ theo tên đã cấu hình và kiểu dữ liệu tương thích cho từng phiên.

## 3. User Stories

1. Là nhóm sở hữu outbox, tôi muốn thêm cột nội bộ hoặc đổi thứ tự cột mà vẫn giữ hợp đồng sự kiện.

## 4. Hành vi mong đợi

Mỗi RELATION mới thay thế ánh xạ trước đó của cùng mã. Chỉ lấy các trường được khai báo. Nếu thiếu cột bắt buộc, sai kiểu hoặc chưa nhận metadata, dừng xử lý.

## 5. Quyết định thiết kế và kiến trúc

Giữ cache trong phạm vi kết nối. Kiểm tra schema và bảng trước khi ghép tên với vị trí. Phân biệt chuỗi rỗng với SQL NULL.

## 6. Phạm vi loại trừ

Không tự đổi kiểu cột hoặc đưa cột ngoài cấu hình vào payload.

## 7. Tiêu chí nghiệm thu

- [x] Đảo thứ tự và thêm cột không đổi các giá trị logic của sự kiện.
- [x] Ánh xạ sai hoặc chưa tồn tại bị từ chối. Phiên mới không dùng lại metadata cũ.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/source/postgres` với `TestRefreshReordersAndProjectsOnlyConfiguredFields`, `TestMappingFailure` và `TestMappingIsolationAndNulls`. Dùng `TestMappedStreamRefresh` trong `make postgres-check`.

## 9. Rủi ro và khả năng tương thích

Thay đổi tên hoặc kiểu cột cần phối hợp với cấu hình. Ánh xạ cũ không được tiếp tục sử dụng sau thay đổi không tương thích.
