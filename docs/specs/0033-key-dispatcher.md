# [#33] Phân phối bản ghi cho worker theo khóa

## 1. Bối cảnh và vấn đề

Relay hiện xử lý tuần tự nên một aggregate chậm giữ lại mọi aggregate khác. Nếu chỉ thêm goroutine, hai sự kiện của cùng một aggregate có thể chạy đảo thứ tự. [Issue #33](https://github.com/vietthanh1999/cdconnector/issues/33) yêu cầu chia bản ghi cho một số worker cố định theo khóa.

## 2. Mục tiêu và giải pháp

`relay.ProcessRecords` đọc bản ghi từ một channel, chọn worker bằng hàm băm của khóa aggregate và gọi hàm xử lý. Mỗi khóa luôn thuộc về một worker. Mỗi worker xử lý từng bản ghi một.

## 3. User Stories

1. Là người vận hành, tôi muốn các aggregate độc lập chạy song song để một aggregate chậm không chặn worker khác.
2. Là người dùng sự kiện, tôi muốn sự kiện của cùng aggregate giữ đúng thứ tự kể cả khi có lỗi.
3. Là người bảo trì, tôi muốn hủy context dừng mọi worker để không rò rỉ goroutine.

## 4. Hành vi mong đợi

Với các bản ghi A1, B1, A2 và hai khóa thuộc hai worker khác nhau, B1 có thể chạy cùng lúc với A1. A2 chỉ bắt đầu khi A1 đã xử lý thành công.

- Khi channel đầu vào đóng, hàm xử lý hết bản ghi đã nhận rồi trả về nil.
- Khi A1 lỗi, A2 không được xử lý. Context của các worker khác bị hủy, bản ghi còn trong hàng đợi bị bỏ và hàm trả về lỗi đầu tiên.
- Khi context bị hủy, không worker nào nhận thêm bản ghi. Hàm trả về lỗi context.
- Hàm chỉ trả về sau khi mọi worker đã dừng. Các bản ghi đã xử lý của mỗi khóa luôn là một đoạn đầu liên tục.
- Số worker không dương, hoặc sức chứa nhỏ hơn số worker, bị từ chối trước khi đọc bản ghi.

## 5. Quyết định thiết kế và kiến trúc

Khóa gồm loại aggregate và ID aggregate, có độ dài đứng trước để hai cặp khác nhau không ghép thành cùng một chuỗi. Hàm băm là FNV-1a 64 bit nên kết quả không đổi giữa các lần chạy. Worker được chọn bằng phép chia lấy dư. Đổi số worker có thể đổi worker của khóa, nên số này cố định trong một lần chạy.

Tổng sức chứa được chia đều cho các worker, phần dư thuộc về các worker đầu. Phần của mỗi worker gồm cả bản ghi đang xử lý. Bộ phân phối giữ thêm tối đa một bản ghi khi chờ chỗ trống. Mã nằm trong `internal/relay`, nhận channel thông thường và không phụ thuộc vào bộ đệm của [#32](https://github.com/vietthanh1999/cdconnector/issues/32). Thiết kế tuân theo [ADR 0005](../adr/0005-ordering.md).

## 6. Phạm vi loại trừ

Bộ đệm sự kiện thuộc #32. Chưa nối vào CLI, cấu hình YAML, sink hay bộ điều phối ACK. Không tự thử lại, không chuyển khóa giữa các worker và không đổi số worker khi đang chạy.

## 7. Tiêu chí nghiệm thu

- [ ] Phân phối lặp lại một khóa luôn chọn cùng một worker, và kết quả băm không đổi giữa các lần chạy.
- [ ] Các khóa độc lập chạy song song, và hủy context dừng mọi worker.
- [ ] Mỗi khóa giữ đúng thứ tự khi thành công, khi worker lỗi và khi bị hủy.
- [ ] Số bản ghi trong hàng đợi và đang xử lý không vượt quá tổng sức chứa. Giới hạn sai bị từ chối.

## 8. Chiến lược kiểm thử

Kiểm thử đơn vị trong `internal/relay` chạy với `go test -race`. Kết quả băm được so với giá trị cố định. Tính song song được chứng minh bằng hai hàm xử lý chờ lẫn nhau. Thứ tự được kiểm tra trên nhiều khóa và nhiều worker trong cả ba trường hợp. Chạy thêm `make check`.

## 9. Rủi ro và khả năng tương thích

Các khóa cùng worker vẫn phải chờ nhau. Khi hàng đợi của một khóa nóng đầy, việc đọc đầu vào tạm dừng cho mọi khóa. Hàm xử lý phải tôn trọng việc hủy context, nếu không hàm sẽ chờ nó kết thúc. `Sink` hiện yêu cầu gọi tuần tự, nên bước tích hợp phải giải quyết điều này trước khi nhiều worker dùng chung một sink. Thay đổi chỉ thêm API nội bộ mới.
