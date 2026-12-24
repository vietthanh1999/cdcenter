# [#15] Chuyển dòng outbox đã commit thành sự kiện ứng dụng

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #15](https://github.com/vietthanh1999/cdconnector/issues/15) · [PR #75](https://github.com/vietthanh1999/cdconnector/pull/75) · [Hướng dẫn](../architecture.md#domain-events)

## 1. Bối cảnh và vấn đề

Tên cột và kiểu biểu diễn trong cơ sở dữ liệu khác nhau giữa các ứng dụng. Consumer vẫn cần một hợp đồng thống nhất.

## 2. Mục tiêu và giải pháp

Tạo sự kiện từ dữ liệu do ứng dụng cung cấp, bảo toàn định danh và thời điểm nghiệp vụ.

## 3. User Stories

1. Là người tiêu thụ, tôi muốn nhận cùng một OrderPaid dù dịch vụ nguồn dùng tên cột mặc định hay tùy chỉnh.

## 4. Hành vi mong đợi

Giữ ID và aggregate ID dạng chuỗi kể cả số 0 đầu. Đưa thời điểm về UTC, giữ phiên bản, JSON lồng nhau và headers tùy chọn. Một dòng sai làm hỏng cả lô.

## 5. Quyết định thiết kế và kiến trúc

Xác thực từng dòng sau commit trước khi chuyển lô. Giữ XID và end LSN trên lô nội bộ. Lỗi chỉ nêu vị trí dòng và trường logic.

## 6. Phạm vi loại trừ

Không dùng thời điểm commit thay cho thời điểm ứng dụng và không suy diễn schema nghiệp vụ của payload.

## 7. Tiêu chí nghiệm thu

- [x] Hai ánh xạ tương đương tạo cùng sự kiện với đúng ID, thời gian và payload.
- [x] Thiếu giá trị bắt buộc hoặc JSON sai chặn toàn bộ lô trước khi xác nhận.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/source/postgres ./internal/outbox` với `TestEventsPreserveApplicationData` và `TestInvalidRowRejectsWholeBatch`. Dùng `TestReadEventsMappings` trong `make postgres-check`.

## 9. Rủi ro và khả năng tương thích

Dữ liệu lỗi có thể lặp lại sau mỗi lần khởi động. Cần kiểm tra sự kiện nguồn trước khi thử lại.
