# [#16] Kiểm chứng thu nhận outbox trên PostgreSQL thật

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #16](https://github.com/vietthanh1999/cdconnector/issues/16) · [PR #76](https://github.com/vietthanh1999/cdconnector/pull/76) · [Hướng dẫn](../development.md#isolated-outbox-capture)

## 1. Bối cảnh và vấn đề

Kiểm thử từng bản tin riêng lẻ chưa chứng minh bộ đọc ghép đúng giao dịch khi phát sinh rollback và xóa dữ liệu.

## 2. Mục tiêu và giải pháp

Dùng PostgreSQL cô lập để kiểm chứng đường đi từ giao dịch SQL đến lô sự kiện đã commit.

## 3. User Stories

1. Là người bảo trì adapter, tôi muốn kiểm tra đồng thời trường hợp có và không có sự kiện trên giao thức thật.

## 4. Hành vi mong đợi

Rollback lần thanh toán đầu, sau đó commit thanh toán và biên nhận cùng giao dịch. Chỉ sửa đơn hàng rồi xóa dòng outbox. Ghi thêm sự kiện đánh dấu để xác định đã đọc qua các thao tác đó.

## 5. Quyết định thiết kế và kiến trúc

Testcontainers cấp PostgreSQL 17 với cổng động. Khởi tạo publication chỉ INSERT và slot riêng trước thao tác ghi. Thu các lô bằng sink thử nghiệm.

## 6. Phạm vi loại trừ

Không phụ thuộc broker Kafka hoặc cấu hình cơ sở dữ liệu đang dùng của người phát triển.

## 7. Tiêu chí nghiệm thu

- [x] Lô thanh toán chứa OrderPaid rồi ReceiptIssued theo đúng thứ tự nguồn.
- [x] Rollback, sửa riêng bảng nghiệp vụ và xóa dòng outbox không thêm sự kiện trước mốc kiểm tra cuối.

## 8. Chiến lược kiểm thử

Chạy `make capture-check` với Docker. Đối chiếu các lô, thứ tự và dữ liệu trong `TestCommittedOutboxCapture` đến sự kiện đánh dấu.

## 9. Rủi ro và khả năng tương thích

Tái sử dụng slot có thể làm lẫn WAL cũ vào kết quả. Cơ sở dữ liệu và slot thử nghiệm được hủy sau mỗi lượt.
