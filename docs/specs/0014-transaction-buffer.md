# [#14] Giữ các dòng outbox đến khi giao dịch commit

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #14](https://github.com/vietthanh1999/cdconnector/issues/14) · [PR #74](https://github.com/vietthanh1999/cdconnector/pull/74) · [Hướng dẫn](../architecture.md#transaction-buffering)

## 1. Bối cảnh và vấn đề

Một giao dịch có thể ghi nhiều sự kiện rồi bị ngắt trước COMMIT. Phát từng dòng ngay khi đọc sẽ tạo lô không đầy đủ.

## 2. Mục tiêu và giải pháp

Chỉ chuyển toàn bộ lô có dữ liệu sau COMMIT hợp lệ và giới hạn bộ nhớ giữ dòng.

## 3. User Stories

1. Là người tiêu thụ, tôi muốn nhận các sự kiện theo thứ tự ghi của giao dịch đã hoàn tất.

## 4. Hành vi mong đợi

BEGIN lưu XID. INSERT được xếp theo thứ tự nhận. COMMIT khớp trả lô kèm thời điểm và end LSN. Giao dịch không có dòng phù hợp được bỏ qua.

## 5. Quyết định thiết kế và kiến trúc

Giới hạn riêng MaxRows và MaxBytes. Đếm byte của các trường đã ánh xạ kể cả headers. Dòng vượt giới hạn gây ErrTransactionLimit và hủy lô.

## 6. Phạm vi loại trừ

Không chia giao dịch, ghi tạm xuống đĩa hay cập nhật checkpoint khi trả lô.

## 7. Tiêu chí nghiệm thu

- [x] Nhiều dòng chỉ xuất hiện một lần theo đúng thứ tự sau COMMIT.
- [x] Mất kết nối, hủy luồng hoặc vượt giới hạn không chuyển lô một phần và không đẩy checkpoint.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/source/postgres` với `TestTransactionRelease`, `TestTransactionLimits` và `TestIncompleteTransaction`. Chạy `TestTransactionReplayAfterInterruption` qua `make postgres-check`.

## 9. Rủi ro và khả năng tương thích

Giới hạn byte không bao gồm bộ nhớ cấp phát phụ. Khi lô quá lớn, điều chỉnh dung lượng trước khi đọc lại với WAL còn được giữ.
