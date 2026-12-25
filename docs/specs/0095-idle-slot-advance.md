# [#95] Đẩy slot nhàn rỗi khi outbox không có sự kiện

## 1. Bối cảnh và vấn đề

Connector chỉ báo điểm kết thúc của giao dịch outbox cuối cùng đã giao xong. PostgreSQL 15 trở lên không gửi các giao dịch không chạm tới outbox. Khi outbox im lặng còn bảng khác ghi liên tục, slot đứng yên và WAL bị giữ lại cho đến khi đầy đĩa. [Issue #95](https://github.com/vietthanh1999/cdconnector/issues/95) yêu cầu đẩy slot trong trường hợp này mà không mất sự kiện.

## 2. Mục tiêu và giải pháp

Dùng vị trí WAL trong keepalive làm vị trí an toàn khi connector không còn giao dịch nào đang mở, đang đệm hoặc đang chờ xác nhận. Nếu còn, connector bỏ qua vị trí đó và chờ keepalive sau.

## 3. User Stories

1. Là người vận hành, tôi muốn slot tiến lên khi outbox im lặng để PostgreSQL dọn được WAL.
2. Là người vận hành, tôi muốn sự kiện chưa giao xong vẫn giữ slot để không mất dữ liệu.
3. Là người bảo trì, tôi muốn biết vì sao vị trí này an toàn để không nới lỏng nhầm điều kiện.

## 4. Hành vi mong đợi

Phiên bắt đầu ở 100 và outbox im lặng. Bảng khác ghi WAL tới 500, keepalive báo 500, trạng thái kế tiếp gửi 500. Sau đó giao dịch kết thúc ở 620 được nhận nhưng Kafka chưa xác nhận. Keepalive báo 900 không làm slot vượt qua 500. Khi 620 được xác nhận, slot tới 620, rồi keepalive sau đưa slot tới 900.

- Keepalive đến giữa `BEGIN` và `COMMIT` không đổi tiến độ.
- Vị trí thấp hơn tiến độ hiện tại được bỏ qua. Máy chủ có thể gửi vị trí này khi đọc lại WAL cũ sau kết nối.
- Giao dịch đã chuyển cho handler nhưng chưa được đăng ký cũng chặn slot.
- Khi keepalive yêu cầu trả lời, vị trí mới được áp dụng trước khi trả lời.
- Bộ đọc không gắn với bộ điều phối ACK giữ hành vi cũ, slot không tự tiến.

## 5. Quyết định thiết kế và kiến trúc

`relay.Coordinator` vẫn là nơi duy nhất ghi candidate LSN. Bộ đọc giao dịch chỉ đề xuất vị trí keepalive qua `checkpoint.Manager`, kèm điểm kết thúc của giao dịch cuối cùng đã chuyển cho handler. Bộ điều phối nhận đề xuất khi đã đăng ký giao dịch đó và không còn giao dịch chờ. Read LSN được nâng trước candidate nên thứ tự `ReportedLSN ≤ CandidateLSN ≤ ReadLSN` được giữ.

Keepalive được xử lý cùng goroutine và đúng thứ tự với các frame WAL. Lý do vị trí này an toàn được ghi trong [ADR 0008](../adr/0008-idle-slot-advance.md), bổ sung cho [ADR 0003](../adr/0003-delivery.md).

## 6. Phạm vi loại trừ

Giám sát WAL bị giữ thuộc [#44](https://github.com/vietthanh1999/cdconnector/issues/44). Không ghi thêm bảng heartbeat vào cơ sở dữ liệu, không thêm cấu hình YAML và chưa nối vào CLI. Giao dịch mở lâu ở phía PostgreSQL vẫn giữ `restart_lsn`.

## 7. Tiêu chí nghiệm thu

- [x] Khi outbox im lặng và bảng khác ghi liên tục, `confirmed_flush_lsn` tiếp tục tiến lên.
- [x] Một lần giao đang bị giữ vẫn ngăn slot vượt qua giao dịch của nó, kể cả khi có keepalive đến sau.
- [x] Giao dịch outbox còn mở trong lúc slot tiến lên vẫn được giao sau khi commit, kể cả sau khi kết nối lại.
- [x] Keepalive giữa giao dịch, vị trí cũ và giao dịch chưa đăng ký không làm candidate tiến lên.

## 8. Chiến lược kiểm thử

Ba tiêu chí đầu chạy trên PostgreSQL thật qua `make postgres-check`. Tiêu chí thứ ba dùng một kết nối riêng giữ giao dịch outbox mở, chờ slot vượt qua vị trí của lệnh ghi, ngắt kết nối rồi mới commit. Tiêu chí cuối dùng máy chủ giả và kiểm thử đơn vị của bộ điều phối. Chạy thêm `make check`, `make docs-check` và `go test -race`.

## 9. Rủi ro và khả năng tương thích

Nhận sai một vị trí sẽ làm mất sự kiện mà không báo lỗi, nên mọi điều kiện không chắc chắn đều giữ slot đứng yên. Sau khi giao xong, slot có thể dừng ở vị trí lớn hơn điểm kết thúc của giao dịch cuối cùng. Kiểm thử hiện có đang so sánh bằng cần đổi sang kiểm tra không thấp hơn điểm đó. Chữ ký các hàm công khai hiện có không đổi.
