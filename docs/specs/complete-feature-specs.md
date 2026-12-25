# Bổ sung tiêu chí còn thiếu trong các đặc tả hồi cứu

## 1. Bối cảnh và vấn đề

Mọi issue đã triển khai đều có đặc tả, nhưng 25 bản hồi cứu chỉ ghi hai tiêu chí mỗi bản. Khi đối chiếu với issue gốc, một số yêu cầu đã có mã và kiểm thử lại không xuất hiện trong phần nghiệm thu. Người đọc dễ hiểu nhầm rằng các yêu cầu đó chưa được kiểm chứng.

## 2. Mục tiêu và giải pháp

Mỗi yêu cầu nghiệm thu của issue đã triển khai có một tiêu chí tương ứng cùng tên phép thử trong đặc tả. Bổ sung cho chín bản còn thiếu gồm #3, #4, #7, #10, #18, #21, #22, #66 và #67.

## 3. User Stories

1. Là người bảo trì, tôi muốn đặc tả bao quát đủ yêu cầu của issue để biết hành vi nào đang được kiểm thử bảo vệ trước khi sửa mã.

## 4. Hành vi mong đợi

Người đọc mở đặc tả #66 sẽ thấy tiêu chí về hủy yêu cầu, phân loại lỗi và việc JSON không cần registry, kèm tên phép thử chứng minh. Các tiêu chí cũ giữ nguyên. Yêu cầu nào không có bằng chứng thì không được đánh dấu hoàn tất.

## 5. Quyết định thiết kế và kiến trúc

Thêm tiêu chí vào mục 7 và nguồn kiểm chứng vào mục 8 của từng bản. Giữ mốc đối chiếu ab78dc3 đã ghi ở đầu mỗi bản, nên chỉ viện dẫn phép thử có sẵn tại mốc đó. Các thay đổi về sau nằm trong đặc tả riêng của chúng.

## 6. Phạm vi loại trừ

Không thay đổi mã, kiểm thử hay hướng dẫn sử dụng. Không viết trước đặc tả cho issue chưa triển khai, vì quy trình yêu cầu viết khi bắt đầu từng task. Không lập đặc tả cho các PR cũ không gắn issue. Không đóng #66 và #67 trên GitHub.

## 7. Tiêu chí nghiệm thu

- [x] Từng yêu cầu nghiệm thu của các issue #1 đến #26, #66 và #67 có tiêu chí tương ứng trong đặc tả.
- [x] Mọi phép thử được viện dẫn thêm đều tồn tại và chạy thành công tại mốc ab78dc3.
- [x] Các đặc tả qua kiểm tra cấu trúc, liên kết và có trong mục lục.

## 8. Chiến lược kiểm thử

Đối chiếu thủ công phần nghiệm thu của từng issue với mục 7 của đặc tả. Xuất mã tại ab78dc3 vào thư mục tạm rồi chạy các phép thử đơn vị được viện dẫn. Đối chiếu tên phép thử tích hợp với mã tại mốc đó. Chạy `make spec-check` và `make docs-check`.

## 9. Rủi ro và khả năng tương thích

Chỉ thay đổi tài liệu nên không ảnh hưởng người dùng. Rủi ro chính là ghi nhận quá mức so với bằng chứng, được giảm bằng cách gắn mỗi tiêu chí mới với một phép thử cụ thể.
