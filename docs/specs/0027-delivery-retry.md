# [#27] Gửi lại sự kiện với thời gian chờ tăng dần

## 1. Bối cảnh và vấn đề

Kafka hoặc Schema Registry gián đoạn trong chốc lát hiện làm hỏng cả lần giao và buộc người gọi tự xử lý. Nếu thử lại sai cách, connector có thể bỏ sót sự kiện, đảo thứ tự hoặc lặp vô ích với lỗi vĩnh viễn. [Issue #27](https://github.com/vietthanh1999/cdconnector/issues/27) yêu cầu phục hồi từ lỗi tạm thời mà không bỏ qua bản ghi nào.

## 2. Mục tiêu và giải pháp

`relay.DeliverTransaction` giao trọn một giao dịch và tự thử lại khi gặp lỗi tạm thời. Hàm chỉ báo thành công khi mọi dòng đã được giao. Lỗi vĩnh viễn hoặc thao tác hủy dừng việc thử lại, checkpoint giữ nguyên.

## 3. User Stories

1. Là người vận hành, tôi muốn connector tự phục hồi sau khi broker hoặc registry gián đoạn để không phải can thiệp thủ công.
2. Là người vận hành, tôi muốn lỗi vĩnh viễn hiện ra ngay và biết mỗi lần thử lại để xử lý đúng nguyên nhân.
3. Là người viết consumer, tôi muốn các sự kiện của cùng aggregate kết thúc đúng thứ tự sau khi gửi lại.

## 4. Hành vi mong đợi

Giao dịch có ba dòng A1, B1, A2, trong đó A và B là hai aggregate. A1 lỗi tạm thời còn hai dòng kia thành công. Lần sau chỉ gửi A1 rồi A2. B1 không được gửi lại. A2 có thể lặp nhưng lần xuất hiện cuối cùng của A1 và A2 đúng thứ tự.

- Lần chờ đầu tối đa 200 ms, gấp đôi sau mỗi lần lỗi đến trần 30 giây. Thời gian thực tế được chọn ngẫu nhiên trong nửa trên của khoảng này để nhiều connector không thử lại cùng lúc.
- Không giới hạn số lần thử. Người gọi dừng bằng context, kể cả trong lúc chờ.
- Lỗi tạm thời gồm hết thời gian giao, hàng đợi producer đầy, lỗi Kafka được phân loại là thử lại được và registry gián đoạn. Quyền truy cập, schema, dữ liệu sai và mọi lỗi chưa rõ đều là vĩnh viễn.
- Nếu một lần giao có cả lỗi tạm thời lẫn vĩnh viễn, hàm dừng và trả về các lỗi kèm chỉ số dòng ban đầu.
- Registry gián đoạn giữ nguyên định dạng Avro và không bao giờ chuyển sang JSON.

## 5. Quyết định thiết kế và kiến trúc

`internal/relay` định nghĩa `ErrTransient` và điều khiển việc thử lại. `internal/sink/kafka` gắn dấu này vì chỉ adapter hiểu lỗi của franz-go và registry. Coi lỗi lạ là vĩnh viễn giúp vấn đề mới hiện ra thay vì lặp mãi. Producer vẫn tự thử lại bên trong thời hạn giao. Lớp ngoài chỉ thử lại sau khi mọi dòng đã nhận có kết quả cuối, nên không có hai bản gửi cùng lúc. Kết quả chỉ được trả về khi cả giao dịch thành công, mỗi dòng một kết quả với chỉ số gốc, nên bộ điều phối không đếm trùng. Hàm báo mỗi lần thử lại qua một callback để tầng ngoài ghi log. Thiết kế tuân theo [ADR 0003](../adr/0003-delivery.md) và [ADR 0005](../adr/0005-ordering.md).

## 6. Phạm vi loại trừ

- Tự kết nối lại PostgreSQL thuộc [#28](https://github.com/vietthanh1999/cdconnector/issues/28). Hàng đợi tách việc đọc khỏi việc giao thuộc [#32](https://github.com/vietthanh1999/cdconnector/issues/32).
- Không thêm trường cấu hình YAML, hàng đợi lỗi riêng hay cơ chế bỏ qua sự kiện hỏng. Chưa nối vào CLI.

## 7. Tiêu chí nghiệm thu

- [ ] Sau nhiều lỗi tạm thời, mọi dòng được giao và checkpoint tăng đúng một lần đến cuối giao dịch.
- [ ] Lỗi vĩnh viễn, kể cả khi đi cùng lỗi tạm thời, dừng việc thử lại và giữ nguyên checkpoint.
- [ ] Hủy trong lúc chờ hoặc trong lúc giao dừng việc thử lại và giữ nguyên checkpoint.
- [ ] Lần gửi lại bắt đầu từ dòng lỗi của từng aggregate, giữ thứ tự và không gửi lại aggregate đã xong.
- [ ] Thời gian chờ tăng dần, có ngẫu nhiên và không vượt trần.
- [ ] Hết thời gian giao và registry gián đoạn được coi là tạm thời. Lỗi quyền, thiếu schema, bản ghi quá lớn và lỗi lạ được coi là vĩnh viễn.
- [ ] Với Kafka và registry thật, registry gián đoạn rồi phục hồi vẫn cho đủ sự kiện Avro đúng thứ tự.

## 8. Chiến lược kiểm thử

Năm tiêu chí đầu dùng sink giả và bộ điều phối thật trong `internal/relay`, với thời gian chờ vài mili giây. Phân loại lỗi được kiểm tra trong `internal/sink/kafka` bằng broker không tồn tại và registry giả. Tiêu chí cuối mở rộng `TestOutboxDelivery` với một proxy trả lỗi 503 trước khi phục hồi, chạy bằng `make e2e-check`. Chạy thêm `make kafka-check`, `make check`, `make race` và `make docs-check`.

## 9. Rủi ro và khả năng tương thích

Gửi lại có thể tạo bản trùng, nên consumer vẫn cần khử trùng theo mã sự kiện. Topic không tồn tại được Kafka xếp vào lỗi thử lại được, nên connector sẽ chờ và báo qua callback thay vì dừng. Khi gọi trong handler của bộ đọc, việc thử lại chặn luôn phản hồi tới PostgreSQL. Gián đoạn dài hơn `wal_sender_timeout` sẽ làm mất kết nối, nhưng slot không đổi nên không mất sự kiện. `SubmitTransaction` giữ nguyên hành vi.
