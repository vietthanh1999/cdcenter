# [#12] Giải mã bản tin pgoutput cho outbox

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #12](https://github.com/vietthanh1999/cdconnector/issues/12) · [PR #72](https://github.com/vietthanh1999/cdconnector/pull/72) · [Hướng dẫn](../architecture.md#pgoutput-decoding)

## 1. Bối cảnh và vấn đề

Khung WAL chứa cả biên giao dịch lẫn nhiều loại thay đổi, trong khi chỉ INSERT đúng bảng mới có thể tạo sự kiện.

## 2. Mục tiêu và giải pháp

Giải mã luồng thành các bản tin có kiểu và giữ thứ tự dữ liệu gốc.

## 3. User Stories

1. Là người xây dựng adapter, tôi muốn phân biệt dòng tạm thời với giao dịch đã commit để tránh phát sớm.

## 4. Hành vi mong đợi

BEGIN mở giao dịch. RELATION mô tả cột. INSERT cung cấp tuple đúng thứ tự kể cả NULL. COMMIT giữ riêng commit LSN và end LSN. Bỏ qua UPDATE, DELETE, TRUNCATE và bảng khác.

## 5. Quyết định thiết kế và kiến trúc

Bộ giải mã theo từng luồng kiểm tra độ dài, thẻ trường, mã relation và biên giao dịch trước khi chuyển dữ liệu cho handler.

## 6. Phạm vi loại trừ

Không biến INSERT thành sự kiện ngay tại bước giải mã và không xác nhận slot.

## 7. Tiêu chí nghiệm thu

- [x] Dữ liệu mẫu giữ nguyên thứ tự cột, giá trị NULL và vị trí kết thúc giao dịch.
- [x] Bản tin hỏng hoặc relation chưa biết làm dừng luồng. Thao tác ngoài phạm vi không sinh dòng outbox.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/source/postgres` với `TestDecodeTransaction`, `TestDecodeFiltersNonOutboxChanges` và `TestDecodeRejectsMalformedMessages`. Chạy `make postgres-check` để đối chiếu luồng thật.

## 9. Rủi ro và khả năng tương thích

Nếu gặp khung lỗi giữa giao dịch, phải bỏ phần chưa hoàn chỉnh và đọc lại từ mốc an toàn.
