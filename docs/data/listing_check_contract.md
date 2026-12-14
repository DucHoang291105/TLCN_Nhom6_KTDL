# Hợp đồng Phiếu kiểm tra tin rao

Phiếu tập hợp dữ liệu để người mua chọn tin liên hệ và chuẩn bị câu hỏi xác minh. Các căn cứ giá là thống kê trên giá chào. Các dấu hiệu mang tính gợi ý, với lý do và câu hỏi đi kèm. Phiếu giữ nguyên giá, diện tích và liên kết tin từ dữ liệu hiện có.

| Bảng Trino | Grain | Phạm vi |
|---|---|---|
| `iceberg.gold.fact_listing_check` | `source_id` | Toàn bộ tin bán trong `fact_listing`, gồm cả tin đang thiếu giá hoặc căn cứ so sánh |
| `iceberg.gold.ev_listing_price_history` | `source_id, batch_id` | Mỗi lần quan sát của tin có phiếu |
| `iceberg.gold.ev_listing_dup_links` | `source_id, peer_source_id` | Liên kết có chiều giữa các tin khác nguồn cùng `dup_group_id` |

`fact_listing_check` lấy `price`, `area`, `price_per_m2`, `rooms`, `title`, `ad_url` và khóa chiều từ `fact_listing`. `price_str`, `dq_status`, `dq_reasons`, `snapshot_date`, `batch_id` và `source_record_hash` lấy từ đúng observation tạo ra Silver current. `location_precision` và tên khu vực lấy từ `listing_location`. `check_run_id` là ID do Airflow chuyển qua `LAKEHOUSE_RUN_ID`, hoặc `manual` với runner thủ công. `check_rule_version` và `check_built_at` ghi phiên bản xử lý và thời điểm dựng phiếu.

Để mở phiếu từ BQ3, nối `fact_listing_commute.source_id` với `fact_listing_check.source_id`. Dùng hàng BQ3 có đúng `destination_id` người dùng chọn để hiển thị `road_km`. Phiếu cũng có `commute_destinations`, mảng có thứ tự theo điểm đến chứa `destination_id`, `destination_name`, `road_km` từ BQ3. Hai bảng chi tiết lọc bằng `source_id`.

Các trường `peer_group_id`, `benchmark_level`, `peer_n`, `peer_p25_price_per_m2`, `peer_median_price_per_m2`, `peer_p75_price_per_m2`, `price_ratio`, `price_position` lấy đúng từ BQ2 theo `source_id`. BQ2 hiện tính cho tin đại diện, vì vậy tin thiếu căn cứ theo mã của mình sẽ ghi `BENCHMARK_UNAVAILABLE`.

`verification_flags` là mảng `{code, reason, question}`. `suggested_questions` là mảng `{code, question}`, có thể có câu hỏi riêng `LEGAL_NOT_MENTIONED` khi tiêu đề thiếu thông tin giấy tờ. `missing_data_reasons` là mảng mã. Ngưỡng dưới 50% trung vị với tối thiểu 5 tin và từ khóa tiêu đề là quy tắc tạm thời v1 trong `listing_check_rules.py`, để nhóm xác nhận khi đánh giá tin gốc. Các mã DQ14–DQ16 chỉ biểu thị kết quả kiểm tra tại Silver.

`ev_listing_price_history` giữ `snapshot_date`, `scraped_at`, `record_hash`, `price_str`, giá và giá quan sát trước đó. `is_version_start` và `version_number` liên kết với SCD2. `price_change_pct` là tỷ lệ thập phân so với giá liền trước. `price_change`, `price_change_pct` và `direction` để trống nếu một trong hai giá thiếu hoặc không dương. `missed_batches_between` đếm đợt đã thu thập của chính nguồn nằm giữa hai lần thấy tin. Giá trị này để trống ở mốc đầu và với nguồn historical. Khoảng trống quan sát không xác nhận tin đã bị gỡ hoặc đã bán.

`ev_listing_dup_links` giữ `peer_source`, `peer_ad_url`, `peer_price`, `peer_area` và `peer_record_hash`. Chênh lệch là giá tin đối chiếu trừ giá tin đang mở. Khi cả hai giá dương, `has_price_discrepancy` phản ánh hai giá có khác nhau hay không. Liên kết thể hiện nghi cùng căn dựa trên nhóm nghi trùng hiện có.

## Giao diện đầu ra mô hình

Phiếu đọc các cột sau theo tên từ `fact_listing_price_model` và thêm tiền tố `model_` khi ghi. Các cột tùy chọn chưa có được ghi `NULL` cùng mã thiếu tương ứng.

| Cột nguồn | Kiểu và ý nghĩa |
|---|---|
| `predicted_price_per_m2`, `residual_pct`, `model_version` | Giá tham chiếu theo giá chào, tỷ lệ dư và phiên bản mô hình hiện tại |
| `interval_lower_per_m2`, `interval_upper_per_m2` | Hai giá trị `double` dương, cận dưới không vượt cận trên của khoảng 80% |
| `segment_reliability` | `string` ghi độ tin cậy của phân khúc do người phụ trách mô hình xác định |
| `shap_base_value` | `double` cùng đơn vị và thang đo với `predicted_price_per_m2` |
| `shap_contributions` | `array<struct<feature:string,contribution:double>>`. Danh sách đầy đủ, tên duy nhất, cùng thang đo với dự đoán |

`model_shap_top3` hiển thị tối đa ba đóng góp có trị tuyệt đối lớn nhất. Gold kiểm tra tính cộng được trên toàn bộ danh sách cộng với giá trị nền khi có đầu ra SHAP. Nếu chưa có đầu ra, metric ghi `NO_MODEL_SHAP_SUPPLIED`.

Kiểm định Graph Airflow có 30 task (từ 14/12/2026, sau khi thêm 3 bước BQ4). Fingerprint so sánh nội dung 47 bảng. Cột thời điểm dựng và `check_run_id` là metadata thực thi và được ghi rõ trong danh sách cột loại khỏi phép băm.

## Truy vấn thử trên Trino

Với batch chốt 20/11/2026, bộ lọc BQ3 dưới đây trả về 1.138 tin. Có 65 tin trong bộ lọc mang liên kết nghi cùng căn. Có thể chọn source_id bất kỳ để xem lịch sử và liên kết đối chiếu từ hai bảng chi tiết.

```sql
SELECT c.source_id, c.source, c.price, c.rooms, b.road_km,
       c.price_change_count, c.dup_link_count, c.verification_flags
FROM iceberg.gold.fact_listing_commute AS b
JOIN iceberg.gold.fact_listing_check AS c ON c.source_id = b.source_id
WHERE b.destination_id = 'hcm_shtp'
  AND b.road_km <= 12
  AND c.price > 0 AND c.price <= 4000000000 AND c.rooms >= 2
ORDER BY c.dup_link_count DESC, b.road_km, c.source_id;
```

Ví dụ để đối chiếu lịch sử ngoài bộ lọc này, tin batdongsan_35497582 có giá chào quan sát giảm từ 10 tỷ đồng ở batch 22/09 xuống 9,2 tỷ đồng ở batch 20/11. Bảng lịch sử lưu cả hai mốc và số batch đã thu thập xen giữa.
