# Architecture Record · Day 24 · Track 3

Tài liệu thiết kế hệ multi-agent điều tra khiếu nại thương mại điện tử cho bài **Day 24 · K5 L3A · Track 3** (`src/student_agent/workflow.py`). Toàn bộ dữ liệu nghiệp vụ đi qua **MCP Evidence Gateway** (`ResilientGateway`), mọi quyết định điều phối được ghi thành observable trace (`TraceWriter`), không ghi prompt hay chain-of-thought.

## 1. System overview

Luồng xử lý từ `inputs/<case_id>.json` tới `outputs/<case_id>.json` và `traces/trace.jsonl`:

```mermaid
flowchart TB
    IN["inputs/<case_id>.json"] --> CLI["day24 run (CLI)<br/>emit case_received"]
    CLI --> COORD["Coordinator Agent<br/>phân loại sơ bộ, giao việc, tổng hợp"]

    COORD -- "task_assigned" --> ORD["order-agent<br/>get_order, get_order_items, get_seller"]
    COORD -- "task_assigned" --> PAY["payment-agent<br/>get_payments"]
    COORD -- "task_assigned" --> SHIP["shipment-agent<br/>get_shipment"]
    COORD -- "task_assigned" --> REF["refund-agent<br/>get_refunds"]
    COORD -- "task_assigned" --> POL["policy-agent<br/>get_policy"]

    ORD & PAY & SHIP & REF & POL -- "gateway.call()" --> RG["ResilientGateway<br/>idempotency · retry (max 3) · timeout 60s"]
    RG -- "HTTP + Bearer MCP_API_KEY" --> MCP["MCP Evidence Gateway<br/>(9 tools, per-case scope, audit)"]
    RG -. "GatewayError sau 3 lần" .-> FB["CLI fallback.py<br/>insufficient_evidence (conf=0.2)"]

    ORD & PAY & SHIP & REF & POL -- "tool_result_consumed + handoff" --> COORD
    COORD -- "output nháp + CaseEvidenceBook" --> VER["Verifier Agent<br/>(không gọi MCP tool)"]
    VER -- "verification_completed (PASS / DOWNGRADED)" --> CLI2["CLI validate_output<br/>ghi outputs/*.json + case_finalized"]
```

Ba nguyên tắc kiến trúc cốt lõi:
1. **Least-privilege tool scope:** Mỗi specialist agent chỉ được gọi đúng nhóm tool miền của mình thông qua bảng allowlist `AGENT_TOOL_SCOPE` trong `AgentBus.call_tool()`. Cố tình gọi sai quyền sẽ ném `PermissionError`.
2. **Evidence-only reasoning:** Lời khiếu nại của khách (`customer_message`) chỉ dùng để định tuyến ban đầu giữa nhánh thanh toán (`payment`) và giao hàng (`delivery`) trên đơn `delivered`. Mọi kết luận (`primary_issue`, tiền hoàn BRL, bên chịu trách nhiệm, `data_conflicts`) hoàn toàn dựa vào dữ liệu MCP và nội dung `get_policy(topic)`.
3. **Zero-hallucination verification:** `Verifier` không gọi tool; chỉ kiểm tra chéo 5 nhóm bất biến trên bản nháp và `CaseEvidenceBook` của đúng `case_id`, và tự hạ cấp sang `insufficient_evidence` nếu có bất kỳ vi phạm nào.

## 2. Agent ownership

| Actor | Input | Quyền gọi MCP tool | Trách nhiệm | Output / Handoff |
| --- | --- | --- | --- | --- |
| `coordinator` | `case` (`case_id`, `referenced_order_ids`, `customer_message`, `received_at`) | **Không** gọi MCP tool | Đọc khiếu nại, kiểm tra `order_id`, định tuyến lần lượt các specialist theo trạng thái đơn và miền khiếu nại, phát hiện xung đột nguồn, ghép bản nháp output và chuyển cho `verifier` | Emit `task_assigned` tới từng specialist; chuyển bản nháp + `CaseEvidenceBook` sang `verifier` |
| `order-agent` | `case_id`, `order_id`, danh sách `seller_id` (nếu đơn `unavailable` có item) | `get_order`, `get_order_items`, `get_seller` | Tra cứu tồn tại & trạng thái đơn (`delivered`, `canceled`, `unavailable`, `found=false`), lấy danh sách item (`price`, `freight_value`, `shipping_limit_date`, `seller_id`), và chỉ gọi `get_seller` khi đơn `unavailable` có item thật | Emit `tool_result_consumed` và `handoff` (`ORDER_FOUND` / `ORDER_NOT_FOUND`, `ITEMS_FOUND` / `ITEMS_EMPTY`, `SELLERS_FETCHED`) |
| `payment-agent` | `case_id`, `order_id` | `get_payments` | Truy vấn danh sách thanh toán `captured` (`payment_reference`, `authorization_id`, `payment_value`, `payment_sequential`) để đối chiếu trừ trùng (`duplicate_charge`), thu thừa (`payment_mismatch`), chia phần hợp lệ (`valid_split_payment`) hoặc đơn huỷ/hết hàng đã thu tiền | Emit `tool_result_consumed` và `handoff` (`PAYMENTS_FOUND` / `PAYMENTS_EMPTY`) |
| `shipment-agent` | `case_id`, `order_id` | `get_shipment` | Truy vấn vận đơn (`shipment_id`, `carrier_id`, `handed_to_carrier_at`, `delivered_at`, `estimated_delivery_date`) để so sánh ngày giao theo lịch và thời điểm bàn giao (ngày + giờ) | Emit `tool_result_consumed` và `handoff` (`SHIPMENT_FOUND` / `SHIPMENT_NOT_FOUND`) |
| `refund-agent` | `case_id`, `order_id` | `get_refunds` | Truy vấn trạng thái hoàn tiền trên đơn `canceled` (`pending` kèm `expected_by` 15 ngày hay `failed` kèm `refund_id`, `amount`, `failure_reason`) | Emit `tool_result_consumed` và `handoff` (`REFUNDS_FOUND` / `NO_REFUNDS`) |
| `policy-agent` | `case_id`, `topic` ∈ {`refund`, `late_delivery`, `refund_sla`, `payments`, `data_sources`} | `get_policy` | Tra cứu chính sách nghiệp vụ chính thức cho từng loại vấn đề và chính sách ưu tiên nguồn khi có xung đột dữ liệu | Emit `tool_result_consumed`, `policy_decided` và `handoff` (`POLICY_<TOPIC>_APPLIED`) |
| `verifier` | Bản nháp output, `CaseEvidenceBook`, tập `known_entity_ids` | **Không** gọi MCP tool | Kiểm chéo 5 nhóm bất biến trước khi chốt kết luận; hạ cấp sang `insufficient_evidence` nếu sai bất biến | Emit `verification_completed` (`PASS` hoặc `DOWNGRADED_<REASON>`) và trả output cuối |

Lưu ý: Không agent nào được cấp quyền gọi `get_customer` hay `get_product` vì dữ liệu PII khách hàng và thông số sản phẩm không cần thiết cho bất kỳ loại vấn đề nào trong 11 loại của L3A, giúp tránh phơi nhiễm dữ liệu và giữ độ chính xác (precision) cho `evidence_refs`.

## 3. Giao tiếp giữa các agent

- **Message envelope & correlation:** Mọi tương tác giữa `coordinator` và các specialist đều đi qua `AgentBus` gắn cứng với đúng một `case_id`. Mỗi lượt giao việc gồm ba sự kiện có cấu trúc theo `trace-event-v1.schema.json`:
  1. `task_assigned` (`actor="coordinator"`, `target="<specialist>"`, `decision_code="..."`)
  2. `tool_result_consumed` (`actor="<specialist>"`, `tool_name="..."`, `evidence_refs=[ref]`)
  3. `handoff` (`actor="<specialist>"`, `target="coordinator"`, `decision_code="..."`, `evidence_refs=[ref]`)
  Riêng `policy-agent` ghi thêm `policy_decided` trước khi `handoff`.
- **Điều kiện handoff và luồng tuyến tính (DAG chống vòng lặp):** Quy trình điều phối là đồ thị có hướng không chu trình (DAG), tối đa 5 lời gọi MCP trên mỗi case:
  1. Bắt buộc bắt đầu bằng `order-agent` (`get_order`). Nếu `found=false` → dừng sớm, chuyển thẳng sang `verifier` với `insufficient_evidence` (`confidence=0.25`).
  2. Nếu `order_status == "canceled"` → gọi `refund-agent` trước: có refund (`pending`/`failed`) thì gọi `policy-agent(refund_sla)` và kết thúc; không có refund thì gọi `payment-agent` + `policy-agent(refund)` và kết thúc.
  3. Nếu `order_status == "unavailable"` → gọi `order-agent(get_order_items)` (+ `get_seller` chỉ khi `items` không rỗng) → `payment-agent` → `policy-agent(refund)`.
  4. Nếu `order_status == "delivered"` → `coordinator` định tuyến theo từ khoá miền (`payment` vs `delivery`):
     - Nhánh `payment`: `order-agent(items)` → `payment-agent` → `policy-agent(payments)` → phân tách `duplicate_charge` (cùng `authorization_id` & `payment_value`), `payment_mismatch` (`sum_captured > sum_items + 0.01`), `valid_split_payment` (`n > 1` và chênh lệch `<= 0.01`). Nếu không phát hiện bất thường thanh toán, rơi xuống nhánh `delivery`.
     - Nhánh `delivery`: `shipment-agent` → kiểm tra xung đột `order_delivered_customer_date` vs `shipment.delivered_at` (nếu lệch thì gọi `policy-agent(data_sources)`) → so sánh **ngày lịch** giao hàng với `estimated_delivery_date`. Giao đúng/trước hạn → `policy-agent(late_delivery)` → `unsupported_claim`. Giao trễ → `order-agent(items)` → `policy-agent(late_delivery)` → so sánh **ngày và giờ** `handed_to_carrier_at > max(shipping_limit_date)` để phân định `late_delivery_seller` và `late_delivery_logistics`.
- **Timeout & cô lập trace:** Timeout 60 giây mỗi lần gọi MCP do `ResilientGateway` quản lý. Trace chỉ ghi `event_type`, `actor`, `target`, `decision_code`, `tool_name`, `evidence_refs` và các `attributes` vô hướng; tuyệt đối không ghi nội dung lời khách, prompt hay chain-of-thought.

## 4. Evidence lifecycle

1. **Thu nhận & kiểm contract:** `connect_gateway` tự động kiểm tra mọi phản hồi MCP theo `contracts/schemas/mcp-evidence-response-v1.schema.json` trước khi trả về cho `ResilientGateway`.
2. **Ghi sổ theo từng case (`CaseEvidenceBook`):** Mỗi `evidence` hợp lệ được lưu theo `evidence_ref` trong `CaseEvidenceBook(case_id)` gắn riêng cho cuộc gọi `solve_case` đó, đồng thời emit ngay `tool_result_consumed` kèm `[evidence_ref]`.
3. **Liên kết có chọn lọc vào output:** Chỉ những `evidence_ref` thực sự tham gia chứng minh kết luận cuối cùng mới được đưa vào `output["evidence_refs"]` (khử trùng lặp, giữ thứ tự). Ví dụ, với `canceled_order_paid` khi `get_refunds` trả rỗng, `output["evidence_refs"]` chỉ trích dẫn `order`, `payment`, `policy(refund)`.
4. **Cách ly giữa các case:** `CaseEvidenceBook` được khởi tạo mới cho từng case; `ResilientGateway.idempotency_key` bao gồm `case_id` và `cli.py` gọi `gateway.forget_case(case_id)` trong khối `finally` ngay sau mỗi case, đảm bảo evidence không bao giờ rò rỉ chéo case.

## 5. Failure policy

| Failure | Retry? | Fallback | Trace event / code |
| --- | --- | --- | --- |
| MCP timeout / 5xx / 429 (`503 service unavailable, try again`) | Có: tối đa 3 lần (`max_attempts=3`), exponential backoff (`base_delay=0.5s`, `max_delay=8s`) + jitter `±25%`, `call_timeout=60s` (`resilience.py`) | Hết 3 lần thử thì `ResilientGateway` ném `GatewayError(ErrorKind.TRANSIENT)`; `cli.py` cô lập lỗi trong 1 case, ghi output `insufficient_evidence` (`confidence=0.2`, refund `0`) bằng `fallback.py` và chạy tiếp các case còn lại | `verification_completed`, `FALLBACK_TOOL_TRANSIENT` |
| Entity not found (`data.found=false` từ MCP) | Không: đây là evidence hợp lệ về sự vắng mặt | `order-agent` bàn giao `ORDER_NOT_FOUND`; `coordinator` kết luận `insufficient_evidence` (`needs_investigation`, `confidence=0.25`, refund `0`), trích dẫn chính `evidence_ref` của `found=false` | `handoff` (`ORDER_NOT_FOUND`), `verification_completed` (`PASS`) |
| HTTP 404 / tool error khớp `NOT_FOUND_MARKERS` | Không: cache âm theo idempotency key trong phạm vi case | `GatewayError(ErrorKind.NOT_FOUND)` → CLI ghi fallback `insufficient_evidence` | `verification_completed`, `FALLBACK_TOOL_NOT_FOUND` |
| Response sai evidence contract / JSON hỏng | Không | `GatewayError(ErrorKind.INVALID_RESPONSE)` → CLI ghi fallback, tuyệt đối không dùng dữ liệu hỏng | `verification_completed`, `FALLBACK_TOOL_INVALID_RESPONSE` |
| LLM lỗi / timeout / JSON hỏng | Workflow hiện dùng luật xác định (`LLM_PROVIDER=""`), không phụ thuộc LLM; nếu bật LLM sẽ đi qua `LLMGateway` (failover + circuit breaker) | Rule fallback bắt buộc (`_classify_complaint_domain`) | Không trace prompt hoặc output LLM |
| Source conflict (`order.order_delivered_customer_date != shipment.delivered_at`) | Không (đây là dữ liệu thực từ 2 nguồn) | `coordinator` gọi `policy-agent` lấy `get_policy(topic="data_sources")`, áp dụng quy tắc ưu tiên `shipment` (`Carrier tracking is authoritative over the order record`), ghi đủ bản ghi vào `data_conflicts` và giảm nhẹ `confidence` từ `0.95` xuống `0.90` | `policy_decided` (`RESOLVE_DELIVERY_DATE_CONFLICT`), `handoff` (`POLICY_DATA_SOURCES_APPLIED`) |
| Invalid specialist result / vi phạm bất biến tại Verifier | Không (tránh vòng lặp sửa ép cho đẹp) | `verifier` phát hiện sai lệch (tổng tiền, status/action, ref chưa tiêu thụ, entity không khớp) và **hạ cấp** bản nháp về `insufficient_evidence` / `needs_investigation` (`confidence=0.2`, refund `0`, chỉ giữ các ref đã xác minh) | `verification_completed`, `DOWNGRADED_<FAILURE_CODE>` |

Kiểm thử offline: `day24 simulate` và `pytest -q` (xem `docs/resilience.md`).

## 6. Verification invariants

Trước khi trả kết quả cho CLI kiểm schema, `verifier` (`_verify_and_finalize`) kiểm tra đầy đủ 5 nhóm bất biến xác định (dùng số học thập phân `Decimal` làm tròn `0.01` với `ROUND_HALF_UP`):

1. **Tổng tiền hoàn (`REFUND_SUM_MISMATCH`):** $\sum \text{refund\_lines}[i].\text{amount\_brl} == \text{recommended\_refund\_brl}$ chính xác tới 2 chữ số thập phân.
2. **Nhất quán trạng thái, tiền hoàn và hành động:**
   - `resolution_actions` không có mã trùng lặp (`DUPLICATE_ACTIONS`);
   - `case_status == "no_action"` bắt buộc `recommended_refund_brl == 0` và `refund_lines == []` (`NO_ACTION_WITH_REFUND`);
   - `case_status == "action_required"` bắt buộc có ít nhất 1 hành động (`ACTION_REQUIRED_WITHOUT_ACTIONS`);
   - `primary_issue == "insufficient_evidence"` bắt buộc `case_status == "needs_investigation"`, `recommended_refund_brl == 0` và `confidence <= 0.4` (`INSUFFICIENT_EVIDENCE_INCONSISTENT`).
3. **Sở hữu và liên kết bằng chứng (`MISSING_EVIDENCE_REFS`, `UNVERIFIED_EVIDENCE_REF`):** Mọi `evidence_ref` trong `output["evidence_refs"]` phải tồn tại trong `CaseEvidenceBook.by_ref` của đúng `case_id` và đã được ghi `tool_result_consumed` trong `CaseEvidenceBook.consumed_refs`.
4. **Tính nhất quán thực thể (`SELLER_PARTY_NOT_IN_ENTITIES`, `REFUND_ENTITY_UNKNOWN`):** Mọi `party_type == "seller"` trong `responsible_parties` phải có `party_id` thuộc `affected_entities.seller_ids`; mọi `refund_lines[].entity_id` khác `null` phải thuộc tập `known_entity_ids` thu được từ MCP trong case (`order_id`, `payment_reference`, hoặc `refund_id`).
5. **Miền giá trị độ tin cậy (`CONFIDENCE_OUT_OF_BOUNDS`):** `0.0 <= confidence <= 1.0`, phản ánh đúng mức chắc chắn (`0.95` khi bằng chứng đầy đủ và nhất quán, `0.90` ở nhánh giao trễ khi có `data_conflicts` đã được giải quyết bằng policy `data_sources`, `0.25` khi `order` có `found=false`, `0.20` khi hạ cấp lỗi).

## 7. Reproducibility

- **Môi trường & phiên bản:** Python 3.12 (`requires-python >= 3.11`), môi trường ảo `.venv` cài bằng `python -m pip install -e ".[dev]"` theo ràng buộc trong `pyproject.toml` (`mcp>=2,<3`, `httpx2>=2,<3`, `jsonschema[format]>=4.25,<5`, `python-dotenv>=1.1,<2`).
- **Cấu hình chạy:** `LLM_PROVIDER=""` (rules-only, 100% xác định, không gọi API ngoài, không tốn chi phí token). `MCP_ENDPOINT=http://127.0.0.1:8001/mcp`; `MCP_API_KEY` đọc từ `.env` (không commit vào repo).
- **Concurrency & thứ tự:** `day24 run` xử lý tuần tự 100 case theo thứ tự cố định trong `case-set.json`; các lời gọi MCP trong `solve_case` thực hiện tuần tự theo DAG để tối thiểu hoá số request (352 requests / 100 case ở `fault=0`).
- **Random seed:** Logic suy luận trong `workflow.py` hoàn toàn tất định (không dùng ngẫu nhiên). Thành phần ngẫu nhiên duy nhất trong thí nghiệm nằm ở `--fault-rate` của `day24 mock-server` và jitter `±25%` của `RetryPolicy` trong `resilience.py`.
- **Lệnh tái lập chuẩn:**
  ```powershell
  .\.venv\Scripts\pytest.exe -q
  .\.venv\Scripts\day24.exe validate-inputs
  .\.venv\Scripts\day24.exe mock-server                     # terminal 1 (fault-rate 0)
  .\.venv\Scripts\day24.exe run --note "final"              # terminal 2
  .\.venv\Scripts\day24.exe validate
  .\.venv\Scripts\day24.exe package
  .\.venv\Scripts\day24.exe verify --mssv 2A202603604
  ```
- **Tài nguyên:** Chạy hoàn toàn trên CPU local, không cần GPU; 100 case ở `fault=0` hoàn thành trong <10 giây; ở `fault=0.2` mất ~1–1,5 phút do thời gian chờ exponential backoff giữa các lần retry.
