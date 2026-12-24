# Kiểm soát chất lượng mã và quy trình viết đặc tả

## Bối cảnh

Việc kiểm tra cấu hình kéo theo thư viện HTTP và Avro. Tên trường YAML viết sai có thể khiến hệ thống dùng JSON mặc định. Khi đọc đối tượng JSON để ghi Avro, khóa trùng có thể làm mất dữ liệu. Dự án cũng cần một cách thống nhất để xác định kết quả mong muốn trước mỗi thay đổi.

## Mục tiêu và phạm vi

- Từ task này, mỗi task mới có một đặc tả tiếng Việt riêng trong docs/specs, kể cả khi chỉ sửa tài liệu. Viết và commit đặc tả trước phần triển khai. Khi thay đổi yêu cầu, cập nhật đặc tả trước khi sửa tiếp.
- Tách hướng dẫn về quy trình, kiến trúc và giao sự kiện thành các skill. Tự động kiểm tra các quy tắc đo được.
- Giữ bộ đọc cấu hình độc lập với các thư viện kết nối. Ngăn lỗi mất dữ liệu khi đọc cấu hình và mã hóa Avro.
- Không thay đổi định dạng JSON đầu ra, không viết lại lịch sử các task đã hoàn thành.

## Hành vi mong đợi

CI so sánh nhánh PR với nhánh đích. Commit đầu tiên của task chỉ thêm đặc tả. Lint kiểm tra cấu trúc và dấu hiệu tiếng Việt. Người review đối chiếu nội dung và phạm vi với yêu cầu. Các tài liệu hướng dẫn hiện hành tiếp tục mô tả tính năng đã hỗ trợ.

Trường YAML lạ ở mọi cấp gây lỗi mà không tiết lộ giá trị bí mật. Khi chuẩn bị dữ liệu cho Avro, hai tên trường giống nhau sau giải mã trong cùng một đối tượng gây lỗi trước khi gửi bản ghi.

## Tiêu chí nghiệm thu

- [ ] PR thiếu đặc tả, thêm đặc tả muộn hoặc gộp đặc tả đầu tiên với mã bị từ chối.
- [ ] Lint phát hiện sai ranh giới thư viện và phụ thuộc HTTP gián tiếp trong cấu hình.
- [ ] Các trường viết sai và tên JSON trùng, kể cả tên có ký tự thoát, có kiểm thử hồi quy.
- [ ] Tài liệu, skill và lệnh kiểm tra thống nhất về quy trình và hành vi mới.

## Kế hoạch kiểm thử

Chạy make check, make race và make docs-check. Thử lịch sử Git hợp lệ và sai thứ tự. Kiểm tra PostgreSQL, Kafka và luồng giao sự kiện từ đầu đến cuối bằng Docker.
