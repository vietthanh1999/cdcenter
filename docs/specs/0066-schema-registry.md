# [#66] Tra cứu và lưu tạm writer từ Schema Registry

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #66](https://github.com/vietthanh1999/cdconnector/issues/66) · [PR #86](https://github.com/vietthanh1999/cdconnector/pull/86) · [Hướng dẫn](../architecture.md#value-encoding)
>
> Issue còn mở ở thời điểm đối chiếu. PR #86 đã đưa [phần triển khai fc4a76d](https://github.com/vietthanh1999/cdconnector/commit/fc4a76d1a77dc030ad0b4d58adebe8d0f177be2b) vào main.

## 1. Bối cảnh và vấn đề

Tra schema cho từng sự kiện làm tăng độ trễ. Lấy bản mới nhất có thể âm thầm đổi hợp đồng của sự kiện cũ.

## 2. Mục tiêu và giải pháp

Đọc writer đã đăng ký từ registry ngoài theo subject và revision cố định, trả về schema đã phân tích cùng ID.

## 3. User Stories

1. Là nhóm quản lý schema, tôi muốn một revision mới không tự thay đổi cách connector mã hóa dữ liệu đang gửi.

## 4. Hành vi mong đợi

Ánh xạ topic, loại sự kiện và phiên bản ứng dụng chọn writer. Các yêu cầu đồng thời cho cùng writer dùng chung lượt tải. Hủy một người chờ không hủy kết quả của người khác.

## 5. Quyết định thiết kế và kiến trúc

Mỗi connector có client chỉ đọc, lưu tối đa 128 kết quả thành công theo thứ tự thêm. Hạn HTTP năm giây, phản hồi tối đa 1 MiB. Phân biệt lỗi tạm thời, từ chối truy cập, thiếu schema và writer không hợp lệ.

## 6. Phạm vi loại trừ

Không tự đăng ký, tự thử lại hoặc lưu lỗi vào cache. JSON hoạt động độc lập với registry.

## 7. Tiêu chí nghiệm thu

- [x] Cache có giới hạn, tách biệt endpoint và gộp yêu cầu đồng thời. Lượt tra cứu lỗi có thể thành công ở lượt tiếp theo.
- [x] Revision đã ghim được sử dụng ngay cả khi có revision khác. Lỗi không tiết lộ thông tin đăng nhập.
- [x] Hủy một lần tra cứu trả về ngay lỗi context của người gọi đó.
- [x] Lỗi tạm thời, thiếu schema, từ chối truy cập và ánh xạ không hợp lệ được phân biệt bằng các lỗi riêng.
- [x] Tra cứu chỉ dùng yêu cầu đọc đúng revision đã ghim và không đăng ký schema. JSON khởi tạo và giao sự kiện mà không cần registry.

## 8. Chiến lược kiểm thử

Chạy `go test -race ./internal/schemaregistry` với `TestRegistryCache`, `TestRegistryFailureRecovery` và `TestRegistryCancellation`. Dùng `make e2e-check` đối chiếu writer trên registry thật và đường JSON độc lập.

`TestRegistryCancellation` kiểm tra việc hủy. `TestRegistryFailureRecovery` đối chiếu mã HTTP với từng loại lỗi. `TestRegistryCache` từ chối mọi yêu cầu khác GET tới revision đã ghim.

## 9. Rủi ro và khả năng tương thích

Xóa writer cũ có thể chặn replay khi cache trống. Cần giữ schema và ánh xạ tương ứng trong suốt thời gian hỗ trợ đọc lại.
