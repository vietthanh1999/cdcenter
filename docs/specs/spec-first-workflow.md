# Chuẩn hóa đặc tả tiếng Việt và tích hợp ba skill của Matt Pocock

## 1. Bối cảnh và vấn đề

Mẫu hiện tại chưa tách nhu cầu người dùng, quyết định thiết kế và rủi ro. Người review khó đối chiếu từng nhu cầu với bằng chứng kiểm thử.

## 2. Mục tiêu và giải pháp

Dùng chung mẫu chín phần cho mọi task. Giữ nguyên các skill gốc và đặt quy tắc riêng của CDConnector trong spec-first.

## 3. User Stories

1. Là người triển khai, tôi muốn chốt hành vi và cách kiểm thử trước khi sửa mã để phát hiện sớm yêu cầu còn thiếu.
2. Là người review, tôi muốn CI chỉ ra phần đặc tả chưa hoàn chỉnh để tập trung vào tính đúng đắn của giải pháp.

## 4. Hành vi mong đợi

Task nhỏ có thể viết ngắn. Mỗi task có ít nhất một nhu cầu được đánh số và một tiêu chí dạng danh sách kiểm tra. Lệnh kiểm tra báo lỗi khi thiếu mục, đảo thứ tự, lặp mục hoặc còn lời nhắc.

## 5. Quyết định thiết kế và kiến trúc

Dùng cùng phiên bản upstream đã ghim cho to-spec, to-tickets và implement. Giữ đặc tả trong Git. Phân tách công việc theo kết quả kiểm chứng được. Chỉ cập nhật GitHub khi được phép.

## 6. Phạm vi loại trừ

Không thay đổi hành vi CDC, không tạo ticket từ xa và không sửa nội dung skill gốc.

## 7. Tiêu chí nghiệm thu

- [ ] Ba skill và metadata trùng với phiên bản đã ghim.
- [ ] Mẫu, skill điều phối, hướng dẫn đóng góp và quy tắc lint cùng mô tả chín mục.
- [ ] Kiểm thử chấp nhận đặc tả hợp lệ và từ chối các trường hợp sai đã nêu.

## 8. Chiến lược kiểm thử

Đối chiếu từng tệp với upstream. Dùng kiểm thử bảng cho trường hợp hợp lệ và sai. Chạy make check, make docs-check và kiểm tra lịch sử với nhánh cha.

## 9. Rủi ro và khả năng tương thích

Chuyển đặc tả cũ sang mẫu mới mà vẫn giữ nội dung và lịch sử Git. Lint chỉ nhận diện dấu hiệu tiếng Việt, người review đánh giá ý nghĩa và độ đầy đủ.
