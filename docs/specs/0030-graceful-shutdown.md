# [#30] Tắt êm connector

## 1. Bối cảnh và vấn đề

Hủy context của `RunEventStream` đóng ngay kết nối replication. Sự kiện đang chờ Kafka bị bỏ dở và xác nhận vừa nhận không kịp báo cho PostgreSQL. [Issue #30](https://github.com/vietthanh1999/cdconnector/issues/30) yêu cầu dừng nhận việc mới, chờ việc đang giao trong thời hạn rồi báo tiến độ an toàn.

## 2. Mục tiêu và giải pháp

`app.RunConnector` nối luồng đọc, bộ điều phối ACK và sink, rồi tắt chúng theo thứ tự khi context của người gọi kết thúc. Hàm trả về tiến độ cuối cùng và cho biết việc chờ có hoàn tất hay không.

## 3. User Stories

1. Là người vận hành, tôi muốn việc đã được xác nhận được báo cho slot khi dừng để lần chạy sau không gửi lại chúng.
2. Là người vận hành, tôi muốn việc dừng có thời hạn và giao dịch dang dở được phát lại để không mất sự kiện khi Kafka chậm.

## 4. Hành vi mong đợi

Giao dịch 1 đã được Kafka xác nhận, giao dịch 2 đang chờ thì có yêu cầu dừng. Nếu Kafka trả lời trong thời hạn, slot tiến tới cuối giao dịch 2. Nếu quá hạn, slot dừng ở cuối giao dịch 1 và lần chạy sau nhận lại giao dịch 2.

- Khi bắt đầu dừng, giao dịch mới không được gửi tới sink. Chúng vẫn được đăng ký là chưa giao để checkpoint không thể vượt qua.
- Hết thời hạn chờ thì hủy việc đang giao và trả về `ErrDrainTimeout`. Kết quả chưa hoàn tất không được tính là đã giao.
- Lỗi giao vĩnh viễn trong lúc dừng cũng giữ checkpoint lại và được trả về.
- Luồng tự dừng vì lỗi thì sink vẫn được đóng và lỗi gốc được trả về.
- Dừng sạch trả về lỗi nil. Nhật ký cuối ghi candidate LSN và reported LSN, không ghi nội dung sự kiện.

## 5. Quyết định thiết kế và kiến trúc

Luồng đọc chạy trên context riêng, không bị hủy theo người gọi, nên phản hồi định kỳ của [#26](0026-replication-feedback.md) vẫn hoạt động trong lúc dừng. Thứ tự là dừng nhận, chờ giao, đóng producer, chờ reported LSN đuổi kịp candidate LSN, rồi mới đóng kết nối PostgreSQL. Không cần sửa `stream.go`.

Thành phần nằm trong `internal/app` và nhận luồng đọc qua một hàm, nên không phụ thuộc kiểu của driver. Có hai giới hạn: thời gian chờ giao, và thời gian cho từng bước dọn dẹp sau đó. Thiết kế tuân theo [ADR 0003](../adr/0003-delivery.md).

## 6. Phạm vi loại trừ

`cdc run` hiện chỉ kiểm tra cấu hình rồi thoát. Việc nối luồng chạy vào CLI, bắt SIGTERM và SIGINT, thêm khóa YAML cho thời hạn không thuộc thay đổi này. Người gọi dùng `signal.NotifyContext` để tạo context. Không thêm hàng đợi hay worker song song.

## 7. Tiêu chí nghiệm thu

- [x] Dừng bình thường chờ việc đang giao, báo tiến độ đã xác nhận cho slot và nhả slot.
- [x] Dừng quá hạn không báo giao dịch dang dở và lần chạy sau nhận lại giao dịch đó.
- [x] Giao dịch đến sau yêu cầu dừng không được gửi và checkpoint không vượt qua nó.
- [x] Producer được đóng trước kết nối replication, kể cả khi quá hạn.
- [x] Lỗi của luồng, lỗi giao và lỗi đóng sink đều được trả về.
- [ ] SIGTERM hoặc SIGINT gửi tới tiến trình `cdc` kích hoạt trình tự này. Phụ thuộc vào luồng chạy trong CLI.

## 8. Chiến lược kiểm thử

Kiểm thử đơn vị dùng luồng và sink giả để kiểm tra thứ tự, thời hạn và lỗi, chạy với `-race`. Kiểm thử tích hợp trong `make capture-check` dùng PostgreSQL thật, đọc `confirmed_flush_lsn` và trạng thái `active` của slot sau mỗi lần dừng. Chạy thêm `make check`.

## 9. Rủi ro và khả năng tương thích

Phản hồi cuối là một lần ghi vào socket, không phải bằng chứng slot đã lưu bền. Nếu mất kết nối đúng lúc dừng, sự kiện đã giao có thể đến lại, đúng với hợp đồng ít nhất một lần. Sink không tôn trọng context sẽ không được đóng và lỗi được trả về. Các hàm hiện có giữ nguyên chữ ký.
