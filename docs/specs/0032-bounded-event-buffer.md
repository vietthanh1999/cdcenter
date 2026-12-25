# [#32] Bộ đệm sự kiện có giới hạn

## 1. Bối cảnh và vấn đề

Khi Kafka chậm hơn PostgreSQL, sự kiện chờ giao tăng dần. Chỉ giới hạn số lượng chưa đủ vì payload có kích thước khác nhau. [Issue #32](https://github.com/vietthanh1999/cdconnector/issues/32) yêu cầu giới hạn bộ nhớ của hàng đợi và cho phép dừng mọi thao tác đang chờ.

## 2. Mục tiêu và giải pháp

`relay.EventBuffer` là hàng đợi FIFO trong bộ nhớ với hai giới hạn độc lập: số sự kiện và số byte dữ liệu. Bên ghi chờ khi thiếu chỗ. Bên đọc lấy sự kiện ra và trả lại chỗ trống.

## 3. User Stories

1. Là người vận hành, tôi muốn hàng đợi có giới hạn để connector không cạn bộ nhớ khi Kafka chậm.
2. Là người bảo trì, tôi muốn hủy hoặc đóng được thao tác đang chờ để connector dừng mà không treo goroutine.

## 4. Hành vi mong đợi

Với giới hạn 3 sự kiện và 100 byte, hàng đợi đang giữ một sự kiện 80 byte. Sự kiện 30 byte tiếp theo phải chờ dù còn hai chỗ. Khi sự kiện 80 byte được lấy ra, sự kiện 30 byte được nhận.

- Sự kiện có kích thước đúng bằng giới hạn byte vẫn được nhận khi hàng đợi trống.
- Sự kiện lớn hơn toàn bộ giới hạn byte bị từ chối ngay với `ErrEventTooLarge`. Hàng đợi không đổi. Người gọi phải dừng luồng, không được bỏ qua sự kiện.
- Bên ghi được nhận theo lượt, nên sự kiện nhỏ đến sau không vượt sự kiện lớn đang chờ.
- Hủy context trả về lỗi của context. Thao tác lỗi không thêm hoặc lấy sự kiện nào.
- Đóng hàng đợi trả về `ErrBufferClosed` cho bên ghi đang chờ và bên ghi mới. Bên đọc vẫn lấy hết sự kiện còn lại rồi mới nhận `ErrBufferClosed`. Đóng nhiều lần là an toàn.

## 5. Quyết định thiết kế và kiến trúc

Hàng đợi nằm trong `internal/relay` vì mỗi phần tử mang `TransactionRef` và chỉ số dòng để đối chiếu kết quả giao. Kích thước là tổng độ dài các trường chuỗi, payload, khóa và giá trị header. Cách tính này gần với `TransactionLimits` và không gồm chi phí cấu trúc của Go. Giới hạn số sự kiện chặn phần chi phí đó.

Kích thước được ghi lại lúc nhận để phần trả lại luôn bằng phần đã tính. Người gọi không được sửa payload hoặc header sau khi thêm. Thiết kế tuân theo [ADR 0003](../adr/0003-delivery.md) và [ADR 0006](../adr/0006-packages.md).

## 6. Phạm vi loại trừ

Chia sự kiện cho worker thuộc [#33](https://github.com/vietthanh1999/cdconnector/issues/33). Sự kiện đã lấy ra không còn được tính vào giới hạn. Không ghi tạm ra đĩa, không thêm cấu hình YAML, không đo metrics và chưa nối vào luồng đọc hoặc CLI.

## 7. Tiêu chí nghiệm thu

- [ ] Không giới hạn nào bị vượt khi nhiều bên ghi và đọc dùng payload có kích thước khác nhau.
- [ ] Lấy sự kiện ra trả lại chỗ và cho bên ghi đang chờ tiếp tục, với cả giới hạn số lượng và byte.
- [ ] Đóng hàng đợi giải phóng mọi bên ghi và bên đọc đang chờ. Sự kiện đã nhận vẫn đọc được.
- [ ] Hủy context dừng thao tác đang chờ mà không đổi nội dung hàng đợi.
- [ ] Sự kiện quá lớn bị từ chối ngay. Giới hạn không dương bị từ chối khi khởi tạo.
- [ ] Sự kiện ra theo đúng thứ tự vào và giữ nguyên tham chiếu giao dịch.

## 8. Chiến lược kiểm thử

Kiểm thử đơn vị trong `internal/relay/buffer_test.go` bao phủ mọi tiêu chí. Kiểm thử đồng thời so tổng số sự kiện và byte thực tế trong hàng đợi với giới hạn trong lúc nhiều goroutine ghi và đọc. Chạy `go test -race -count=1 ./internal/relay`, `make check` và `make docs-check`.

## 9. Rủi ro và khả năng tương thích

Bộ nhớ thực tế lớn hơn giới hạn byte do chi phí của Go và các sự kiện đang giao. Sự kiện lớn đang chờ có thể giữ các sự kiện nhỏ phía sau, đổi lại nó không bị chờ mãi. Đây là thành phần mới, không đổi API hay cấu hình hiện có.
