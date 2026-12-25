# [#52] Đóng gói CDConnector thành Docker image

## 1. Bối cảnh và vấn đề

Người vận hành hiện phải tự biên dịch `cdc` để chạy, nên khó triển khai cùng một bản trên nhiều máy. [Issue #52](https://github.com/vietthanh1999/cdconnector/issues/52) yêu cầu một image tối giản, chạy bằng người dùng không phải root.

## 2. Mục tiêu và giải pháp

Người vận hành dựng image từ mã nguồn vừa clone, gắn tệp cấu hình vào container và chạy `cdc` với cùng tham số như bản cục bộ.

## 3. User Stories

1. Là người vận hành, tôi muốn chạy connector từ một image nhỏ, không có quyền root, để giảm bề mặt tấn công.
2. Là người vận hành, tôi muốn gắn cấu hình từ bên ngoài để không phải dựng lại image hay đưa mật khẩu vào image.

## 4. Hành vi mong đợi

- `docker run cdconnector:local --help` in hướng dẫn của `cdc` và thoát với mã 0.
- Khi gắn `configs/example.yaml` vào `/etc/cdconnector/config.yaml` và truyền `POSTGRES_DSN`, lệnh mặc định báo cấu hình có một connector hợp lệ rồi thoát với mã 0.
- Khi thiếu tệp cấu hình, container thoát với mã 1 và báo lỗi.

## 5. Quyết định thiết kế và kiến trúc

Bước dựng dùng image Go khớp với `.go-version` và tắt CGO để tạo tệp thực thi tĩnh. Bước chạy dùng `distroless/static-debian12:nonroot`, có sẵn chứng chỉ CA, không có shell và chạy với UID 65532. `ENTRYPOINT` dạng exec để `cdc` là PID 1 và nhận tín hiệu trực tiếp. `.dockerignore` chỉ cho phép `go.mod`, `go.sum`, `cmd` và `internal` vào ngữ cảnh dựng, nên tệp bí mật cục bộ không lọt vào.

## 6. Phạm vi loại trừ

Không đẩy image lên registry và chưa thêm job CI. Tắt êm thuộc [#30](https://github.com/vietthanh1999/cdconnector/issues/30). Việc nối luồng đọc vào CLI cũng nằm ngoài phạm vi này.

## 7. Tiêu chí nghiệm thu

- [ ] Image dựng được từ bản checkout sạch và chạy CLI với UID khác 0.
- [ ] Container đọc được cấu hình gắn từ bên ngoài ở chế độ chỉ đọc.
- [ ] Image có chứng chỉ CA và không chứa shell.
- [ ] Container đang chạy xử lý SIGTERM và tắt êm. Tiêu chí này chờ #30, vì `cdc run` hiện kiểm tra cấu hình xong là thoát.

## 8. Chiến lược kiểm thử

`make docker-check` dựng image rồi chạy thử: kiểm tra người dùng của image, `--help`, cấu hình gắn chỉ đọc, trường hợp thiếu cấu hình, chứng chỉ CA và việc không có shell. Dựng thêm từ một bản `git archive` để xác nhận bản checkout sạch là đủ. Test so khớp phiên bản Go trong `Dockerfile` với `.go-version`. SIGTERM chưa thể kiểm chứng bằng container thật khi tiến trình chưa chạy lâu dài. Chạy thêm `make check`.

## 9. Rủi ro và khả năng tương thích

Tệp cấu hình trên máy chủ phải cho UID 65532 đọc. Image không có shell nên không thể `docker exec` để gỡ lỗi. Tag của image nền có thể thay đổi nội dung theo thời gian. Bản chạy cục bộ và định dạng cấu hình giữ nguyên.
