# [#10] Cấp phát và mở lại logical replication slot

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #10](https://github.com/vietthanh1999/cdconnector/issues/10) · [PR #69](https://github.com/vietthanh1999/cdconnector/pull/69) · [Hướng dẫn](../architecture.md#logical-replication-slot)

## 1. Bối cảnh và vấn đề

Tạo lại một slot đã mất có thể bỏ qua các giao dịch phát sinh từ lần chạy trước.

## 2. Mục tiêu và giải pháp

Tách khởi tạo lần đầu khỏi phục hồi để luôn đọc đúng vị trí đã xác nhận.

## 3. User Stories

1. Là người vận hành, tôi muốn kết nối lại bằng slot cũ mà không đặt lại tiến độ.

## 4. Hành vi mong đợi

Khi cấp phát lần đầu có thể tạo slot logic bền vững dùng pgoutput. Khi phục hồi, slot thiếu gây ErrSlotMissing. Slot hợp lệ trả về confirmed_flush_lsn đã lưu.

## 5. Quyết định thiết kế và kiến trúc

Dùng phiên replication để tạo và phiên SQL để kiểm tra loại slot, plugin, cơ sở dữ liệu, trạng thái sử dụng và khả năng giữ WAL. restart_lsn phục vụ giữ WAL.

## 6. Phạm vi loại trừ

Không tự xóa, đặt lại hoặc đẩy tiến độ của slot. Không xuất snapshot khi cấp phát.

## 7. Tiêu chí nghiệm thu

- [x] Mở lại slot tương thích bảo toàn vị trí đã xác nhận.
- [x] Slot vật lý, đang có consumer khác hoặc có trạng thái WAL không an toàn đều bị từ chối.
- [x] Slot dùng plugin khác, thuộc cơ sở dữ liệu khác hoặc là slot tạm bị từ chối với lỗi gợi ý cách xử lý.

## 8. Chiến lược kiểm thử

Chạy `make postgres-check`. Kiểm tra `TestSlotReopenPreservesProgress`, `TestSlotRejectsPhysical`, `TestSlotRejectsActiveConsumer` và `TestSlotPositionValidation`.

`TestSlotPositionValidation` thử riêng từng trạng thái không tương thích.

## 9. Rủi ro và khả năng tương thích

Tên slot dùng chung trong cụm. Nếu WAL mất, phải đối soát sự kiện còn lưu trước khi chủ động cấp phát slot mới.
