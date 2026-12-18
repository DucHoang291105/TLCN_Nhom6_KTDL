# Hợp đồng Phiếu kiểm tra tin rao

Phiếu tập hợp dữ liệu để người mua chọn tin liên hệ và chuẩn bị câu hỏi xác minh. Các căn cứ giá là thống kê trên giá chào. Các dấu hiệu mang tính gợi ý, với lý do và câu hỏi đi kèm. Phiếu giữ nguyên giá, diện tích và liên kết tin từ dữ liệu hiện có.

| Bảng Trino | Grain | Phạm vi |
|---|---|---|
| `iceberg.gold.fact_listing_check` | `source_id` | Toàn bộ tin bán trong `fact_listing`, gồm cả tin đang thiếu giá hoặc căn cứ so sánh |
| `iceberg.gold.ev_listing_price_history` | `source_id, batch_id` | Mỗi lần quan sát của tin có phiếu |
| `iceberg.gold.ev_listing_dup_links` | `source_id, peer_source_id` | Liên kết có chiều giữa các tin khác nguồn cùng `dup_group_id` |
| `iceberg.gold.dim_land_price_hcm_2026` | `land_price_row_id` | Bảng giá đất TP.HCM 2026 (NQ `87/2025/NQ-HĐND`, 12 kỳ Công báo `62+63`–`84+85`, 169 bảng, 11.043 dòng có giá) |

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

## Kênh tham chiếu 2 — Bảng giá đất TP.HCM 2026 (NQ 87/2025/NQ-HĐND)

- Bảng Gold `iceberg.gold.dim_land_price_hcm_2026` được dựng từ `config/land_price_hcm_2026.csv` (trích từ 12 kỳ Công báo TP.HCM số `62+63` đến `84+85` năm 2026, lưu checksum SHA-256 tại `config/land_price_hcm_2026_manifest.json` và đối chiếu mẫu 30 dòng tại `docs/validation/land_price_hcm_2026_spotcheck_30.json`).
- `fact_listing_check` bổ sung 5 cột cho tin bán đủ điều kiện tại TP.HCM (chỉ `nha_pho`, `dat`, `biet_thu`; loại trừ `can_ho`):
  - `land_ref_price_per_m2` (`double`, VNĐ/m²): trung vị giá đất ở Vị trí 1 (mặt tiền) theo mức khớp ưu tiên `DUONG` → `PHUONG` → `QUAN`.
  - `land_ref_level` (`string`): `DUONG`, `PHUONG`, `QUAN`, hoặc `KHONG`.
  - `land_ref_ward` (`string`): phường/xã mới dùng để tra giá. Để trống khi mức khớp là `QUAN` hoặc `KHONG`.
  - `land_price_ratio` (`double`): `price_per_m2 / land_ref_price_per_m2`.
  - `land_price_flag` (`string`): `LOW_OUTLIER` (`< P5`, kiểm tra đầu tiên), `BELOW_STATE_PRICE` (từ P5 đến `< 1,0×`, mức nhẹ vì giá tham chiếu là giá mặt tiền), `NORMAL`, `HIGH_OUTLIER` (`> P95`), hoặc `NULL`.
- **Đối chiếu phường cũ → phường mới:** `config/hcm_ward_mapping_2025.csv` có 1.023 dòng cho 940 cặp quận cũ – phường cũ và 168 phường, xã, đặc khu mới. Nguồn là NQ 1685/NQ-UBTVQH15, kèm NQ 1278/NQ-UBTVQH15 và NQ 1111/NQ-UBTVQH14 cho tên phường cũ hơn. Cột `source`, `clause` ghi căn cứ từng dòng. `scripts/build_hcm_ward_mapping_2025.py` dựng lại file này.
- **Phường cũ bị chia cho nhiều phường mới (78 cặp):** lần lượt chọn phường mới ghi sẵn trong địa chỉ tin, phường mới có con đường của tin trong bảng giá, rồi phường chính (`is_main = 1`, là phường mới được nhiều tin cùng phường cũ ghi nhất).
- **Tin không ghi quận cũ:** lấy phường mới ghi sẵn trong địa chỉ. Nếu địa chỉ không ghi và tên phường vừa là phường mới vừa là phường cũ của nơi khác (ví dụ Phường Tân Thành ở Phú Mỹ và ở Quận Tân Phú), hệ thống để mức `KHONG`, không đoán.
- **Khớp tên đường:** bỏ dấu, khoảng trắng, số nhà và các chữ “hẻm”, “mặt tiền”, rồi so trùng hoàn toàn tên đường trong đúng phường mới. Không dùng so khớp gần đúng.
- **Vị trí đất:** bảng giá ghi giá Vị trí 1 (mặt tiền). Theo Điều 6 NQ 87/2025, Vị trí 2 bằng 50% Vị trí 1, Vị trí 3 bằng 80% Vị trí 2, Vị trí 4 bằng 80% Vị trí 3. Mức thấp nhất vì thế là 32% giá mặt tiền. Tin trong hẻm có tỷ lệ dưới 1,0 chưa chắc thấp hơn giá Nhà nước áp cho chính thửa đó.
- **Điểm nối phần B (Huy):** nếu có file ngưỡng chốt `config/land_price_thresholds.json` (`{"thresholds": {"nha_pho": {"p5": ..., "p95": ...}, ...}}`), job đọc trực tiếp; khi chưa có file, job tính phân vị P5/P95 thực nghiệm theo từng loại hình.

Kiểm định Graph Airflow có 31 task (sau khi thêm bước `gold.land_price_ref`). Fingerprint so sánh nội dung 48 bảng. Cột thời điểm dựng và `check_run_id` là metadata thực thi và được ghi rõ trong danh sách cột loại khỏi phép băm.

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
