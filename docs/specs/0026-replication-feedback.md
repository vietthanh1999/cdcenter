# [#26] Gửi tiến độ an toàn về PostgreSQL

## 1. Bối cảnh và vấn đề

Bộ đọc hiện luôn báo vị trí ban đầu của slot, dù Kafka đã nhận sự kiện. PostgreSQL vì thế giữ WAL ngày càng nhiều và gửi lại toàn bộ sự kiện sau mỗi lần kết nối lại. [Issue #26](https://github.com/vietthanh1999/cdconnector/issues/26) yêu cầu báo tiến độ an toàn do [bộ điều phối ACK](0025-transaction-ack.md) xác định.

## 2. Mục tiêu và giải pháp

Trong lúc đọc, connector định kỳ báo mốc an toàn cho PostgreSQL và trả lời ngay khi máy chủ yêu cầu. Slot tiến lên sau khi Kafka xác nhận mọi sự kiện cần thiết, và không bao giờ vượt giao dịch còn dang dở.

## 3. User Stories

1. Là người vận hành, tôi muốn slot tiến theo các sự kiện đã giao để PostgreSQL giải phóng WAL và không gửi lại toàn bộ lịch sử khi khởi động lại.
2. Là người bảo trì, tôi muốn một callback bị treo giữ slot ở trước giao dịch của nó để không mất sự kiện.

## 4. Hành vi mong đợi

Slot ở 100, hai giao dịch kết thúc ở 120 và 140. Khi 140 giao xong trước, các phản hồi vẫn báo 100. Khi 120 giao xong, phản hồi kế tiếp báo 140 và `confirmed_flush_lsn` của slot lên 140.

- Phản hồi được gửi mỗi giây, kể cả khi không có WAL mới. Yêu cầu của máy chủ được trả lời ngay, không chờ chu kỳ.
- Gửi lỗi làm dừng luồng và giữ nguyên mốc đã báo. Khi kết nối lại, luồng tiếp tục từ vị trí của slot.
- Phiên checkpoint không khớp vị trí hiện tại của slot bị từ chối trước khi bắt đầu đọc. Người gọi tạo phiên mới từ `ReadSlotPosition`.
- Vị trí WAL cuối do máy chủ quảng bá không bao giờ được dùng làm mốc an toàn.

## 5. Quyết định thiết kế và kiến trúc

Mỗi mốc có một nơi ghi duy nhất. `ReadTransactions` ghi mốc đã đọc tại `COMMIT` trước khi gọi handler, bộ điều phối ghi mốc an toàn, còn `ReadStream` ghi mốc đã báo sau khi gửi thành công. Các hàm đọc nhận `checkpoint.Manager` làm tham số bắt buộc để không thể vô tình đọc mà bỏ qua phản hồi. Phản hồi được gửi trong cùng vòng lặp với việc nhận WAL, nên chỉ có một nơi ghi vào kết nối. Ba vị trí write, flush và apply cùng dùng mốc an toàn như trước. Thiết kế tuân theo [ADR 0003](../adr/0003-delivery.md).

## 6. Phạm vi loại trừ

- Tự kết nối lại thuộc [#28](https://github.com/vietthanh1999/cdconnector/issues/28). Phản hồi lần cuối khi tắt thuộc [#30](https://github.com/vietthanh1999/cdconnector/issues/30). Kiểm thử khôi phục đầy đủ thuộc [#31](https://github.com/vietthanh1999/cdconnector/issues/31).
- Chưa đẩy slot khi outbox im lặng mà các bảng khác vẫn ghi. PostgreSQL 15 trở lên không gửi giao dịch rỗng, nên việc này cần quy tắc riêng cho vị trí trong keepalive.
- Không thêm trường cấu hình cho chu kỳ và chưa nối vào CLI.

## 7. Tiêu chí nghiệm thu

- [ ] Sau khi Kafka thật xác nhận mọi sự kiện, `confirmed_flush_lsn` đạt đúng LSN kết thúc của giao dịch cuối.
- [ ] Khi một callback của giao dịch trước bị giữ, slot không vượt qua giao dịch đó dù giao dịch sau đã xong và PostgreSQL đã nhận thêm phản hồi.
- [ ] Phản hồi được gửi định kỳ khi luồng nhàn rỗi. Yêu cầu của máy chủ được trả lời mà không chờ chu kỳ.
- [ ] Khung WAL đến thành nhiều mảnh qua nhiều chu kỳ phản hồi vẫn được đọc nguyên vẹn.
- [ ] Gửi lỗi giữ nguyên mốc đã báo. Phiên checkpoint cũ bị từ chối.
- [ ] Sau khi kết nối lại, giao dịch đã xác nhận không được gửi lại và giao dịch mới vẫn đến.

## 8. Chiến lược kiểm thử

Tiêu chí đầu mở rộng `TestOutboxDelivery` và chạy bằng `make e2e-check`. Tiêu chí hai và sáu chạy trên PostgreSQL thật qua `make postgres-check`, quan sát slot và `pg_stat_replication`. Các tiêu chí còn lại dùng máy chủ giả qua `net.Pipe` để kiểm soát thời điểm mà không cần chờ lâu. Chạy thêm `make capture-check`, `make check`, `make race` và `make docs-check`.

## 9. Rủi ro và khả năng tương thích

Chữ ký của các hàm đọc nội bộ thay đổi, hiện chỉ có test gọi chúng. Handler chậm vẫn trì hoãn phản hồi vì chạy cùng vòng lặp. Một dòng lỗi vĩnh viễn giữ slot và WAL theo chủ ý. Slot đã tiến thì không lùi lại được, nên người dùng cần giữ hàng outbox nếu muốn phát lại lịch sử.
