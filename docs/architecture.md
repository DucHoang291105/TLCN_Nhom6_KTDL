# Kiến trúc pipeline đang sử dụng

```mermaid
flowchart TD
    C[CSV crawl: Batdongsan, Guland, Nhadatvui] --> B[Bronze Parquet trên MinIO]
    H[CSV historical: sáu nguồn] --> B
    B --> S[Silver Iceberg: observation, current, SCD2, location, feature]
    S --> G[Gold Iceberg: dimensions, listing, lifecycle, BQ1-BQ3, mô hình giá, phiếu kiểm tra]
    G --> T[Trino]
    T --> U[Superset: tổng quan, BQ1-BQ3 và chất lượng dữ liệu]
    A[Airflow: thứ ba và thứ sáu, 22 giờ Việt Nam] -. điều phối và chặn lỗi .-> B
    A -. điều phối và chặn lỗi .-> S
    A -. điều phối và chặn lỗi .-> G
    R[Iceberg REST Catalog: SQLite lưu trên volume] -. metadata .-> S
    R -. metadata .-> G
    P[PostgreSQL: metadata Airflow và Superset] -.-> A
    P -.-> U
```

Compose chỉ chứa các dịch vụ của pipeline trên.
Các volume cũ được giữ nguyên; không cần xóa dữ liệu khi đổi chế độ vận hành.

## Cửa sổ vận hành

Catalog SQLite hiện chỉ được kiểm chứng theo chế độ một cửa sổ ghi Spark,
sau đó một cửa sổ truy vấn Trino/Superset. Không tuyên bố hỗ trợ đọc/ghi đồng thời.

```powershell
# Chặn chuyển chế độ nếu Spark hoặc DAG vẫn còn hoạt động.
python -m src.orchestration.environment write
# Chạy pipeline, chờ verify xong.
python -m src.orchestration.environment read
```

`listing_history` cập nhật SCD2 bằng MERGE, partition theo `snapshot_date`.
Các bảng Core và Gold còn lại vẫn rebuild. `current` là bản mới nhất đã quan
sát; vắng hai batch không có nghĩa là đã bán. Ngày thiếu của từng nguồn được
ghi trong `config/source_gaps.json` và `docs/validation/crawl_inventory.json`.

## Tái lập và bản chốt

`scripts/validate_defense.ps1` chạy toàn bộ suite, lưu log riêng trong
`outputs/defense/<run_id>/`, chạy DAG 31 tác vụ, kiểm tra đủ 48 bảng qua hai rebuild và xuất
`docs/validation/defense_verification.json`. File này gắn kết quả với checksum
code/config, toàn bộ input và các JSON minh chứng của đúng lần chạy.

Tag `v1.1-bao-ve` chỉ được tạo khi suite PASS, code/input/minh chứng không đổi,
working tree sạch và CI xanh trên chính commit được tag. Nếu bổ sung dữ liệu
sau đó, chạy lại suite và tạo bản phát hành tiếp theo; không di chuyển tag cũ.

Cửa sổ đọc yêu cầu bản công bố đã kiểm định theo đúng code/input hiện tại; xem [công bố và phục hồi](operations/publication_and_recovery.md).

Job `gold.land_price_ref` nạp Bảng giá đất TP.HCM 2026 từ `config/land_price_hcm_2026.csv`.
Job `gold.listing_check` tra giá đất theo `config/hcm_ward_mapping_2025.csv`, dựng phiếu và hai bảng chi tiết trước `verify_gold`.
Schema và cách nối với BQ3, mô hình giá và giao diện nằm trong [hợp đồng Phiếu kiểm tra tin rao](data/listing_check_contract.md).
