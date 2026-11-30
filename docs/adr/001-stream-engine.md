# ADR-001: Stream engine

- Trạng thái: Accepted (2026-11-26)
- Chặn: Phase 2

## Quyết định

**Apache Flink**, job viết bằng **Flink SQL** (Table API), submit bằng `sql-client.sh -f`.

| Thành phần | Version / artifact | Kiểm chứng |
|---|---|---|
| Flink image | `flink:1.19.3-scala_2.12-java17` | image có sẵn trên máy dev (2026-11-26) |
| Kafka connector | `org.apache.flink:flink-sql-connector-kafka:3.3.0-1.19` | Maven Central HTTP 200 |
| JDBC connector | `org.apache.flink:flink-connector-jdbc:3.2.0-1.19` | Maven Central HTTP 200 |
| PostgreSQL driver | `org.postgresql:postgresql:42.7.4` | Maven Central HTTP 200 |

## Lý do

- Chủ dự án chọn Flink (theo đề cương môn học).
- Flink SQL đủ cho yêu cầu §10 (event-time window TUMBLE/HOP, watermark, JDBC upsert sink, Kafka sink)
  mà không cần thêm build Java/Maven hay PyFlink vào repo.
- Flink 1.19.3 khớp image đã có; connector có bản build cho 1.19.
