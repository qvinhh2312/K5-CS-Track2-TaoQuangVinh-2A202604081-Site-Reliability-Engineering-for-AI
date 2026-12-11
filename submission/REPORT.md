# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: Tào Quang Vinh · MSSV: 2A202604081 · Máy đo (CPU, số lõi, OS, Python): Intel Core i5-11400H @ 2.70 GHz (6 nhân / 12 luồng), Windows (AMD64), Python 3.14.7, seed 25. Mọi tệp trong `results/` (kể cả `results/before/` và `results/steps/`) sinh trên cùng máy này (xem `meta` trong từng tệp).

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`.

## Phần A: SLI, SLO và baseline

**A1.** SLI đã chọn và lý do tách TTFT/TPOT:

- **Availability SLI** = số request gateway trả `200` / tổng request khách gửi, đo ở gateway. Mọi `429`, `503`, `504`, kể cả 503 do shed hay breaker, đều tính là lỗi vì người dùng thấy lỗi. SLO: ≥ 99% trong 30 ngày (`submission/slo.json`).
- **Latency SLI** = tỉ lệ request thành công có TTFT ≤ 800 ms, đo từ lúc gateway nhận request đến token đầu (gồm hàng đợi, retry, backoff). SLO: p95 TTFT ≤ 800 ms. `good_rate` trong `results/*.json` gộp cả hai điều kiện (thành công **và** TTFT ≤ 800 ms); đó là SLI tôi theo dõi chính.
- **TPOT** (ms/token) theo dõi riêng, không đặt SLO trong lab.

Lý do tách: hai số do hai cơ chế khác nhau quyết định. TTFT phụ thuộc hàng đợi decode slot, prefill, retry/backoff ở gateway; TPOT phụ thuộc tốc độ decode của model. Ở baseline (`results/baseline.json`) TTFT p50 = 131,8 ms còn TPOT p50 = 8,5 ms/token; tổng thời gian trung bình 398,9 ms (tính từ `total_ms` trong `results/baseline.requests.jsonl`) ≈ TTFT + 31 khoảng × 8,5 ms. Gộp thành một "latency" tổng thì con số đổi theo `max_tokens` (câu trả lời dài trông như "chậm") và che mất chỗ người dùng streaming cảm nhận độ trễ là token đầu. Ngược lại, hàng đợi làm TTFT xấu đi mà TPOT gần như không đổi: ở `results/before/fairness.json` TTFT p50 của `shop` lên 5 947,4 ms trong khi TPOT p50 vẫn 8,5 ms. Chỉ nhìn tổng sẽ không biết nên sửa gateway hay đổi model.

**A2.** p95 TTFT tự tính và so với `results/baseline.json`:

Baseline: tenant `shop`, tải open-loop Poisson 8 req/s trong 15 s, không lỗi. Thực tế sinh 137 request (≈ 9,13 req/s), cả 137 đều `200`, `mean_attempts` = 1,0, `fallback_share` = 0, `meets_slo` = true.

```python
import json
rs = [json.loads(l) for l in open("results/baseline.requests.jsonl")]
t = sorted(r["ttft_ms"] for r in rs if r["status"] == 200)
print(len(t), t[min(len(t) - 1, int(0.95 * len(t)))])   # 137 191.7
```

| | p50 | p95 | p99 |
|---|---:|---:|---:|
| `results/baseline.json` | 131,8 | 191,7 | 261,2 |
| Tự tính, nearest-rank (chỉ số `int(0,95·137)` = 130) | 131,8 | 191,7 | 261,2 |
| Tự tính, nội suy tuyến tính (kiểu `numpy.percentile`) | | 183,1 | |

Khớp chính xác khi dùng cùng cách lấy percentile với `lab.py` (nearest-rank trên mẫu đã sắp xếp, chỉ tính request `200`). Nội suy tuyến tính lệch 8,6 ms: với 137 mẫu, p95 chỉ do khoảng 7 mẫu đuôi quyết định nên khoảng cách giữa hai mẫu liền kề cũng đủ đổi kết quả. Vì vậy khi báo p95 phải ghi kèm cỡ mẫu và cách tính. TTFT lớn nhất 312,1 ms, không request nào vượt 800 ms.

Kiểm Little: L = λ·W ≈ 9,13 req/s × 0,399 s ≈ 3,6 request đồng thời, dưới 6 decode slot của `main-large`. Request gần như không xếp hàng nên TTFT baseline chỉ là TTFT gốc của model (0,12 s × hệ số ngẫu nhiên 0,7–1,3) cộng overhead HTTP.

**A3.** Error budget 30 ngày (phút, số request lỗi ở 300 req/phút):

- 30 ngày = 43 200 phút. Budget = (1 − 0,99) × 43 200 = **432 phút** (7,2 giờ) được phép hỏng hoàn toàn.
- Ở 300 req/phút: 300 × 43 200 = 12 960 000 request, budget = 1% = **129 600 request lỗi**; chia đều là 4 320/ngày, 180/giờ (3 req/phút khi burn rate = 1).
- Quy đổi: kịch bản `outage` của starter (`results/before/chaos.json`, success 0) kéo dài 1 giờ ở 300 req/phút tiêu 18 000 request ≈ 13,9% budget tháng.

## Phần B: Resilience dưới chaos

**B1.** Bảng trước/sau theo từng hook (cộng dồn; mỗi dòng là một lượt `lab.py chaos` với `policy.py` chụp lại trong cùng thư mục):

| Thay đổi | errors: success / p95 / amp | outage: success / p95 / amp | ratelimit: success / p95 / amp |
|---|---|---|---|
| starter (`results/before/chaos.json`) | 0,7681 / 164,2 ms / 1,0 | 0,0 / — / 1,0 | 0,8519 / 180,8 ms / 1,0 |
| + `is_retryable` {429, 5xx}, `backoff_delay` full jitter + `retry-after`, `max_attempts` = 3 (`results/steps/1-retry/`) | 1,0 / 229,4 ms / 1,29 | 0,0 / — / 3,0 | 0,9259 / 2 168,2 ms / 1,321 |
| + `fallback_model` = `fallback-small` (`results/steps/2-fallback/`) | 1,0 / 212,1 ms / 1,29 | 1,0 / 232,9 ms / 4,0 | 0,963 / 3 102,5 ms / 1,556 |
| + `CircuitBreaker` (5 lỗi liên tiếp, mở 2 s, 1 request probe) (`results/steps/3-breaker/`) | 1,0 / 214,3 ms / 1,29 | 1,0 / 183,3 ms / 1,304 | 0,9259 / 2 160,7 ms / 1,444 |
| + token bucket và shedding của Phần C, vẫn retry 429 (`results/steps/4-retry-429/`) | 1,0 / 211,6 ms / 1,29 | 1,0 / 194,1 ms / 1,261 | 0,9136 / 2 142,3 ms / 1,37 |
| **Bản nộp**: bỏ 429 khỏi `is_retryable` (`results/chaos.json`) | **1,0 / 212,9 ms / 1,29** | **1,0 / 178,2 ms / 1,261** | **0,8519 / 176,4 ms / 1,123** |

Đọc bảng theo cơ chế:

- **Retry** sửa `errors`: 20% lỗi độc lập, 3 lần thử thì xác suất hỏng cả ba ≈ 0,2³ = 0,8%. Khuếch đại đo được 1,29, sát lý thuyết 1 + 0,2 + 0,04 = 1,24. Backoff full jitter `U(0, min(0,4 s; 0,05·2ⁿ⁻¹))` chỉ cộng vài chục ms nên p95 TTFT tăng từ 164,2 lên 229,4 ms, vẫn xa 800 ms. Nhưng retry vô ích khi model chết hẳn: `outage` vẫn 0% mà khuếch đại tăng lên 3,0, tức gateway đập vào model chết gấp 3 lần.
- **Fallback** cứu `outage` (success 1,0, `fallback_share` = 1,0) nhưng khuếch đại lên 4,0: mỗi request vẫn thử 3 lần trên `main-large` đã chết rồi mới sang model nhỏ.
- **Circuit breaker** cắt phần lãng phí đó: sau 5 lỗi liên tiếp, request đi thẳng sang fallback; mỗi 2 s chỉ một **request** probe được vào `main-large`. Probe đó vẫn đi qua vòng retry nên có thể gọi tới 3 lần rồi mới sang fallback. Log `outage` cho thấy đúng vậy: bản nộp có 63 request chỉ 1 lượt gọi (thẳng sang fallback) và 6 request probe có `attempts` = 4 (3 lần `main-large` + 1 lần fallback), tức (63 + 6 × 4) / 69 = 87 / 69 = 1,261 (`results/chaos-outage.requests.jsonl`, `results/chaos.json`); bước 3 là (62 + 7 × 4) / 69 = 90 / 69 = 1,304 (`results/steps/3-breaker/`). Khuếch đại giảm từ 4,0 xuống 1,304 (bản nộp 1,261), p95 TTFT từ 232,9 xuống 183,3 ms (bản nộp 178,2 ms) vì đa số request không phải chờ ba lần thất bại. Có thể giảm thêm nếu policy biết request đang là probe để chỉ cho nó 1 lần thử, nhưng hook `is_retryable`/`backoff_delay` không nhận thông tin đó.
- Bản nộp đạt cả ba ngưỡng của rubric: `errors` 1,0 ≥ 0,97, `outage` 1,0 ≥ 0,95, khuếch đại 1,29 và 1,261 ≤ 1,6.

**B2.** Status được retry và lý do:

- **Retry**: `500`, `502`, `503`, `504` (`RETRYABLE` trong `submission/policy.py`). Đây là lỗi tạm thời phía provider (quá tải, sập một phần, timeout) nên gọi lại sau một khoảng ngẫu nhiên có xác suất thành công cao. Số đo `errors` ở trên cho thấy điều đó: 0,7681 → 1,0.
- **Không retry**: `400`, `401`, `403`, `404`, `422` là lỗi tất định, cùng request sẽ hỏng y hệt. Retry chúng (1) nhân tải lên provider mà không cứu được request nào; (2) làm người dùng chờ thêm 2 lượt backoff mới nhận cùng một lỗi; (3) gateway ghi mọi status provider trả về khác `200` vào `CircuitBreaker.record(False)`, nên vài request sai payload liên tiếp (`400`/`422` từ provider), mỗi request lại retry thêm 2 lần, đủ **mở breaker của một model đang khỏe** và đẩy mọi tenant khác sang fallback. Key client sai thì không tới được bước này: gateway trả `401 bad_api_key` ngay ở bước auth, trước bucket và breaker. `401`/`403` từ phía provider (key của gateway bị thu hồi, hết hạn) thì có tới breaker, và retry chúng còn (4) có thể kích hoạt cơ chế chặn lạm dụng của provider với cả API key.
- **429** cũng không retry trong bản nộp, lý do ở B3.

**B3.** Đánh đổi `retry-after` với TTFT ở `ratelimit`:

Provider trả `retry-after` = `max(1, round(wait))`, tức **luôn ≥ 1 s**, đã lớn hơn ngưỡng 800 ms. Vì vậy request nào thành công nhờ chờ `retry-after` thì chắc chắn trễ SLO TTFT. So hai lượt có cùng policy, chỉ khác 429 có nằm trong `is_retryable` hay không:

| `ratelimit` | success | good_rate | p95 TTFT | amp | ghi chú (đếm từ `chaos-ratelimit.requests.jsonl`) |
|---|---:|---:|---:|---:|---|
| Retry 429, chờ `retry-after` (tối đa 2 s) (`results/steps/4-retry-429/`) | 0,9136 | 0,8025 | 2 142,3 ms | 1,37 | 74 thành công, trong đó 9 request TTFT > 800 ms (lớn nhất 4 121,0 ms); lỗi: 4 `breaker_open`, 2 `shed`, 1 `provider_429` |
| Không retry 429 trên cùng model (`results/`) | 0,8519 | 0,8519 | 176,4 ms | 1,123 | 69 thành công, 0 request vượt 800 ms (lớn nhất 265,0 ms); lỗi: 9 `provider_429`, 3 `breaker_open` |

Chờ `retry-after` tăng success thêm 6,2 điểm nhưng **giảm** `good_rate` (0,8519 → 0,8025), kéo p95 TTFT từ 176 ms lên 2,1 s (vi phạm SLO latency) và đốt thêm quota của chính key đang bị giới hạn (khuếch đại 1,37 so với 1,123). Fallback không giúp được vì quota ITPM tính theo API key chứ không theo model: `fallback-small` gọi bằng cùng key nên cũng nhận 429.

Tôi chọn **không retry 429** (gần với fail fast): giữ SLO TTFT, `good_rate` cao hơn, không tự khuếch đại tải lên một quota đã cạn. Cần nói rõ hành vi thực tế: `is_retryable(429)` = False chỉ làm gateway `break` khỏi vòng retry của model hiện tại; vòng ngoài duyệt model (`vlab/gateway.py`, đoạn `for mi, model in enumerate(models)`) vẫn chạy tiếp, nên gateway thử `fallback-small` **một lần** rồi mới trả 429. Lỗi trả về vẫn là 429, nên client hoặc UI có thể tự quyết định chờ ("đang bận, thử lại sau vài giây") thay vì gateway giữ kết nối 2–4 s. Phần success mất đi là vấn đề capacity, không sửa được bằng retry: cần xin nâng ITPM, chia tải qua nhiều key/region, hoặc cache prompt. Nguồn của khuếch đại 1,123 (91 lượt gọi cho 81 request, `results/chaos.json`), đếm từ `results/chaos-ratelimit.requests.jsonl`: 68 request thành công ngay trên `main-large` (1 lượt); 3 request `breaker_open` (1 lượt: `main-large` bị breaker chặn, chỉ gọi `fallback-small` và nhận 429); 9 request `provider_429` và 1 request thành công qua fallback, mỗi request 2 lượt (`main-large` trả 429, rồi thử `fallback-small` một lần). 10 lượt dư đó đều là lượt thử fallback. Thử fallback cho 429 gần như vô ích vì cùng key, cùng bucket ITPM: chỉ 1/10 lượt thành công. Muốn thật sự fail fast thì gateway phải bỏ qua fallback khi lỗi là 429, nhưng hook hiện tại không cho policy làm việc đó. Thêm một cái giá: gateway (frozen) ghi 429 là lỗi của breaker, nên 5 lần 429 liên tiếp mở breaker `main-large` và sinh 3 request `breaker_open`. Bản production nên để breaker bỏ qua 429 và không fallback trên lỗi quota.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** Cách chọn `tenant_rate_per_s`, `tenant_burst`:

Capacity của provider: `main-large` có 6 decode slot, thời gian phục vụ mỗi request W ≈ 0,40 s (trung bình `total_ms` 398,9 ms ở `results/baseline.requests.jsonl`), nên thông lượng tối đa ≈ 6 / 0,40 ≈ 15 req/s (khớp mức "~15 req/s" mà `lab.py fairness` in ra). Hai ràng buộc:

1. Không được chặn tải bình thường của tenant hợp lệ: `shop` ở baseline và chaos chạy 8 req/s danh nghĩa, thực đo 9,13 req/s (`results/baseline.json`: 137 request / 15 s). Rate phải > 9,13 req/s, nếu không chính `shop` bị 429 ngay cả khi không có sự cố: với rate 8 req/s, 15 s baseline chỉ nạp 8 × 15 = 120 token cộng burst ban đầu, ít hơn 137 request thực tế. Kết quả bản nộp xác nhận rate 10 không chặn `shop`: `results/baseline.json` có 137/137 request `200`, và `results/chaos.json` không có `tenant_rate_limit` nào.
2. Tenant ồn cộng tenant thường không được vượt capacity: `noisy` bị chặn ở 10 req/s, cộng `shop` 5 req/s ≈ 15 req/s ≈ capacity; phần dao động còn lại do shedding (C2) đỡ.

Chọn **`tenant_rate_per_s` = 10**, **`tenant_burst` = 20** (2 s tải của một tenant, hấp thụ dao động Poisson). Bucket khởi đầu chỉ với 1 s token (10), không phải đầy 20: với bucket đầy, `noisy` xả 20 request ngay giây đầu và làm `shop` bị shed trong 2 s đầu. Kết quả bản nộp (`results/fairness.json`): `noisy` bị chặn 196/305 request bằng `429 tenant_rate_limit`, `shop` không bị bucket chặn request nào.

**C2.** 503 sớm so với xếp hàng, số `shop`/`noisy` trước và sau:

| `fairness` (`noisy` 30 req/s + `shop` 5 req/s, 10 s) | `shop` success / good_rate | `shop` p50 / p95 TTFT | `noisy` good_rate | tổng request tốt |
|---|---:|---:|---:|---:|
| Starter (`results/before/fairness.json`) | 0,9722 / 0,1389 | 5 947,4 / 9 926,0 ms | 0,0557 | 22 / 341 |
| Bản nộp (`results/fairness.json`) | 0,9722 / **0,9722** | 154,4 / 344,4 ms | 0,3443 | 140 / 341 |

Ở starter, `shop` thành công 35/36 request (1 request `504` vì chờ quá `request_timeout_s` 10 s) nhưng chỉ 13,9% đạt SLO: mọi request đều vào hàng đợi FIFO chung trước 6 slot, và `noisy` chiếm hàng đợi. Little cho thấy rõ: starter có λ ≈ 30,9 request thành công/s × W ≈ 5,92 s ≈ 183 request nằm trong hệ thống, trong khi chỉ 6 đang được decode; phần còn lại đứng chờ và ai đến sau cũng chờ vài giây. Một request đã chắc chắn trễ SLO vẫn chiếm slot đúng như một request tốt, nên xếp hàng không cứu được ai mà làm mọi người cùng trễ (chỉ 22 request tốt trên 341).

Bản nộp từ chối sớm theo hai tầng: token bucket chặn phần vượt rate của `noisy` (196 × 429), `should_shed` trả 503 khi `inflight` ≥ `max_inflight` = 12 (≈ 2 × 6 slot, hàng đợi tối đa ~6 request ≈ 0,4 s chờ), hoặc ≥ 9 khi p95 TTFT gần đây > 700 ms. Trong hệ thống còn L ≈ 14 req/s × 0,44 s ≈ 6, đúng bằng số slot. Mỗi request được nhận đều chạy ngay, p95 TTFT 344 ms. Một 503 trả về sau vài ms cho phép client retry hoặc báo người dùng ngay, tốt hơn để họ chờ 6–10 s rồi vẫn trễ SLO. Tổng request tốt tăng từ 22 lên 140 với cùng tải. Cái giá: `shop` vẫn có 1 request bị shed (503) lúc `noisy` dồn tải, nên `shop.good_rate` = 0,9722 chứ chưa đạt 1,0.

**C3.** Token bucket khi có nhiều replica và bản production:

- Bucket trong bộ nhớ là trạng thái **cục bộ của từng tiến trình**. Gateway chạy 3 replica sau load balancer thì mỗi replica có một bucket riêng cho mỗi tenant, nên `noisy` được tới 3 × 10 = 30 req/s, gấp đôi capacity của provider: cô lập tenant mất tác dụng. Chia rate cho số replica (10/3 mỗi replica) cũng sai khi LB phân tải không đều hoặc khi autoscale đổi số replica.
- Production cần bucket **dùng chung**: Redis, với thao tác "refill theo thời gian + lấy token" viết thành **một script Lua** để chạy nguyên tử (GET rồi SET riêng rẽ thì hai replica cùng đọc 1 token và cùng lấy). Key theo tenant, có TTL; lấy giờ từ Redis (`TIME`) để không lệch đồng hồ giữa các replica; khi Redis lỗi thì fail-open có giới hạn cục bộ thay vì chặn toàn bộ.
- Giới hạn **theo token chứ không theo request**: chi phí và quota của provider tính theo input/output token (ITPM/OTPM), một request 8k token nặng gấp trăm lần request 72 token. Bucket nên trừ `input_tokens` ước lượng lúc nhận và trừ bù `output_tokens` thực tế khi stream xong, đặt ngưỡng tổng ITPM của các tenant dưới quota của key ở provider để tránh 429 như kịch bản `ratelimit`.
- Thêm: hạn mức khác nhau theo tenant (`bank` ưu tiên hơn `batch`), hàng đợi ưu tiên thay vì FIFO, và export số request bị chặn/shed theo tenant ra metric để cảnh báo.

## Phần D: Capacity, đầu gối, Little's law

**D1.** Đầu gối trước và sau, goodput theo offered:

Tải open-loop Poisson, 3 tenant chia đều, mỗi bậc 6 s.

| offered (req/s) | goodput starter | success / good_rate starter | p95 TTFT starter | goodput bản nộp | success / good_rate bản nộp | p95 TTFT bản nộp |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 3,5 | 1,0 / 1,0 | 157,0 | 3,5 | 1,0 / 1,0 | 166,7 |
| 8 | 6,33 | 1,0 / 1,0 | 175,4 | 6,33 | 1,0 / 1,0 | 198,1 |
| 12 | 11,83 | 1,0 / 1,0 | 396,2 | 11,83 | 1,0 / 1,0 | 404,8 |
| 16 | **16,83** | 1,0 / 0,9619 | 772,8 | 16,67 | 0,9524 / 0,9524 | 464,0 |
| 20 | 7,67 | 1,0 / 0,3966 | 1 460,6 | 16,33 | 0,8448 / 0,8448 | 502,1 |
| 24 | 7,17 | 1,0 / 0,2966 | 3 128,8 | 16,67 | 0,6897 / 0,6897 | 493,8 |
| 28 | 3,0 | 1,0 / 0,1017 | 5 129,9 | **16,83** | 0,5706 / 0,5706 | 513,4 |

(Nguồn: `results/before/ramp.csv`, `results/ramp.csv`.)

Hai bản có **cùng đầu gối**: `first_step_below_slo_rps` = 16 và `max_goodput_rps` = 16,83 ở cả `results/before/ramp_meta.json` lẫn `results/ramp_meta.json`. Policy không tăng capacity (vẫn 6 slot), nên không dời được đầu gối. Khác biệt thật nằm ở **chuyện xảy ra sau đầu gối**, bậc 20–28 req/s:

- **Starter**: goodput **sụp** từ 16,83 xuống 7,67 → 7,17 → 3,0 req/s, trong khi success vẫn 1,0 ở mọi bậc. Mọi request đều được nhận rồi xếp hàng, p95 TTFT lên 1,5 s → 3,1 s → 5,1 s. Đây là kiểu "khỏe trên dashboard availability, chết với người dùng": càng nhiều tải, càng ít request đạt SLO.
- **Bản nộp**: goodput giữ ở **mặt phẳng 16,33–16,83 req/s** đến 28 req/s, p95 TTFT không vượt 514 ms. Phần tải vượt capacity bị gateway từ chối sớm bằng shedding và token bucket (success giảm từ 0,8448 xuống 0,5706, nhưng mọi request được nhận đều đạt SLO: good_rate = success ở mọi bậc) thay vì kéo mọi request cùng trễ. Goodput ở 28 req/s = 16,83 = 100% `max_goodput_rps`, đạt ngưỡng ≥ 80%.

**D2.** Kiểm Little's law:

- Thời gian phục vụ một request trên `main-large`: TTFT gốc 0,12 s + 31 khoảng × 0,008 s ≈ 0,37 s; đo thực tế ở baseline W ≈ 0,40 s (398,9 ms, gồm overhead HTTP). Với S = 6 slot: λ_max = S / W ≈ 6 / 0,40 ≈ **15 req/s**.
- So với số đo: `max_goodput_rps` = 16,83 ở cả hai bản, cao hơn lý thuyết khoảng 12%. Lý do: `lab.py` tính goodput = số request **đến** trong 6 s mà đạt SLO, chia 6. Các request đến cuối bậc được phục vụ xong sau khi bậc kết thúc (hàng đợi xả nốt), nên con số đo được là thông lượng ngắn hạn có "mượn" thời gian sau bậc, không phải thông lượng duy trì được. Ở các bậc bão hoà (20–28 req/s), bản nộp giữ 16,33–16,83 req/s, sát giới hạn này.
- Kiểm ngược với fairness bản nộp (`results/fairness.requests.jsonl`): λ = 140 request thành công / 10 s = 14 req/s, W = 0,44 s → L ≈ 6,1 ≈ 6 slot: provider chạy đúng ở bão hoà mà không có hàng đợi dài. Starter (`results/before/fairness.requests.jsonl`): L ≈ 30,9 × 5,92 ≈ 183, hơn 30 lần số slot, toàn bộ phần dư là hàng đợi.

**D3.** Số replica cho 60 req/s và giả định:

Giả định: cùng dạng request như lab (≈ 72 input token, 32 output token, W ≈ 0,40 s), tải Poisson chia đều tenant, không tính `fallback-small` vào capacity (chỉ dành cho sự cố), cần p95 TTFT ≤ 800 ms và dự phòng N+1.

- **Provider (`main-large`, 6 slot/replica)**: thông lượng tối đa ≈ 15 req/s/replica, nhưng chạy sát mức đó thì hàng đợi làm TTFT tăng (bậc 16 req/s của starter có p95 772,8 ms, sát ngưỡng). Ở 12 req/s (~80% tải), cả hai bản có good_rate 1,0, không shed, p95 TTFT 396–405 ms (`results/before/ramp.csv`, `results/ramp.csv`), nên lấy **12 req/s/replica** làm mức an toàn. Cần 60 / 12 = 5 replica, cộng 1 dự phòng khi một replica chết hoặc đang deploy → **6 replica provider** (36 slot). Kiểm Little: L = 60 × 0,40 ≈ 24 request đồng thời trên 30 slot của 5 replica ≈ 80% bận.
- **Gateway**: gateway chủ yếu chờ I/O, mỗi replica giữ tối đa `max_inflight` = 12 request ⇒ ≈ 12 / 0,40 ≈ 30 req/s/replica. 60 req/s cần 2 replica, cộng 1 dự phòng → **3 replica gateway**. `max_inflight` mỗi replica nên đặt theo số slot provider phía sau (khoảng 2 × 36 / 3 ≈ 24).
- **Quota**: 60 req/s × 72 token × 60 s ≈ 259 000 ITPM, gấp ~4,3 lần quota 60 000 ITPM/key của provider; mỗi tenant 20 req/s ≈ 86 400 ITPM cũng vượt quota một key. Nếu không xin nâng quota hoặc chia nhiều key thì 60 req/s sẽ gặp đúng kịch bản `ratelimit` dù có đủ replica.
- Token bucket phải chuyển sang Redis (C3), vì với 3 replica gateway, bucket cục bộ cho mỗi tenant gấp 3 lần hạn mức.

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Ngưỡng và % budget mỗi rule:

Burn rate b trong cửa sổ w phút tiêu b × w / 43 200 budget của 30 ngày. Ba rule trong `submission/alerts.json`, mỗi rule cần cả cửa sổ dài lẫn cửa sổ ngắn (≈ 1/12) vượt ngưỡng:

| Rule | Mức | Cửa sổ dài / ngắn | Burn | % budget tiêu trong cửa sổ dài | Hết budget sau | Kết quả (`results/alerts.json`) |
|---|---|---|---:|---:|---|---|
| `page-fast` | page | 60 / 5 phút | 14,4 | 14,4 × 60 / 43 200 = **2%** | ~2,1 ngày | page `fast_burn` sau 34 phút |
| `page-slow` | page | 360 / 30 phút | 6 | 6 × 360 / 43 200 = **5%** | 5 ngày | page `slow_burn` sau 273 phút |
| `ticket-chronic` | ticket | 4 320 / 360 phút | 1 | 1 × 4 320 / 43 200 = **10%** | 30 ngày | ticket `chronic` sau 2 200 phút |

Kết quả: `fast_burn_paged` = true, `slow_burn_paged` = true, `chronic_ticketed` = true, `chronic_paged` = false, `blip_paged` = false, `noise_pages` = 0. Lý do từng trường hợp (tỉ lệ lỗi, thời lượng và budget lấy từ `results/alerts.json`):

- `fast_burn` (25% lỗi, 60 phút, tiêu 4,66% budget): burn ≈ 25, cửa sổ 1 h vượt 14,4 khi đã có ≈ 14,4/25 × 60 ≈ 35 phút lỗi, khớp số đo 34 phút. Cửa sổ 5 phút giúp alert tắt ngay khi sự cố hết, thay vì kéo dài thêm tới 1 giờ theo cửa sổ dài.
- `slow_burn` (8%, 360 phút, tiêu 2,40%): burn 8 không bao giờ chạm 14,4 nên `page-fast` im lặng; cửa sổ 6 h vượt 6 sau ≈ 6/8 × 360 = 270 phút, khớp 273.
- `chronic` (2%, 4 320 phút, tiêu 19,13%): burn 2 không đủ để page (dưới 6 và 14,4) nhưng tiêu gần 1/5 budget tháng nên phải có người xử lý trong giờ hành chính: ticket sau 2 200 phút ≈ 1,5 ngày.
- `blip` (30% trong 3 phút, tiêu 0,29%): cửa sổ ngắn vượt ngưỡng nhưng cửa sổ dài thì không (blip chỉ đẩy burn 1 h lên ≈ 30 × 3/60 = 1,5), nên không page ai vì một sự cố đã tự hết; các spike ngắn khác cũng không sinh page nào (`noise` = 0 cho cả ba rule).

**E2.** Runbook cảnh báo page nhanh (`page-fast`: burn > 14,4 ở cả 1 h và 5 phút):

1. **Triệu chứng**: tỉ lệ request lỗi ở gateway ≥ ~14% liên tục, tức đang tiêu ≥ 2% budget tháng mỗi giờ; giữ nguyên thì hết budget trong khoảng 2 ngày. Acknowledge page trong 5 phút, mở kênh sự cố, ghi giờ bắt đầu.
2. **Xem trước (≤ 5 phút)**, trên log JSON của gateway (`*.requests.jsonl` / log pipeline), lọc `status != 200` trong 15 phút gần nhất rồi group by:
   - `status` và `reason`: `provider_503` / `provider_504` → provider lỗi; `breaker_open` → breaker đã mở, xem fallback; `provider_429` → hết quota; `tenant_rate_limit` → một tenant bị chặn; `shed` → gateway quá tải.
   - `tenant`: lỗi dồn vào một tenant (khả năng do tenant đó) hay đều mọi tenant (khả năng do provider).
   - `model`, `fallback`, `attempts`: fallback có đang gánh không (`fallback_share`), retry có đang khuếch đại không (`attempts` trung bình > 1,5).
   - `ttft_ms` p95 và `correlation_id` của vài request lỗi để mở span (`gen_ai.request.model`, `gen_ai.response.model`, `http.response.status_code`, `app.tenant`, `app.attempts`).
   - Trang trạng thái của provider và các thay đổi gần đây (deploy gateway, đổi `policy.py`, đổi key).
3. **Giảm thiểu, theo thứ tự**, mỗi bước chờ 5–10 phút xem burn 5 phút có giảm không:
   1. Nếu do provider (503/504 trên `main-large`): đảm bảo `fallback_model` đang bật và breaker mở để đi thẳng sang `fallback-small`; nếu breaker chưa mở mà lỗi vẫn cao, giảm `breaker_failure_threshold` hoặc ép route sang fallback.
   2. Nếu khuếch đại tải > 1,5: giảm `max_attempts` xuống 2 để không đập thêm vào provider đang yếu.
   3. Nếu do một tenant (lỗi hoặc tải dồn vào một `tenant`): siết `tenant_rate_per_s` của tenant đó, hoặc tạm khoá key `batch`/`noisy`.
   4. Nếu `shed` hoặc TTFT cao vì quá tải: tạm hạ `max_inflight` để giữ request được nhận trong SLO, scale thêm replica provider/gateway (D3), tạm dừng tải batch.
   5. Nếu `provider_429`: chuyển bớt tải sang key hoặc region dự phòng, liên hệ provider xin nâng quota.
   6. Nếu do một deploy gần đây: rollback trước, điều tra sau.
4. **Escalate**: sau 15 phút burn 5 phút vẫn > 14,4; hoặc fallback cũng lỗi (cả hai model 503); hoặc budget đã tiêu > 10% trong ngày; hoặc nghi lộ dữ liệu hay lỗi bảo mật. Gọi SRE lead, mở ticket với provider kèm `correlation_id`, báo đội CSKH để thông báo khách.
5. **Đóng**: burn 5 phút < 1 liên tục 30 phút và alert đã tự tắt; `fallback_share` về ~0 (đã quay lại model chính); hoàn tác các thay đổi tạm thời (rate, `max_attempts`, `max_inflight`); ghi lại budget đã tiêu; lên lịch postmortem trong 48 giờ nếu tiêu > 2% budget.

**E3.** Postmortem sự cố `fast_burn` (≤ 1 trang):

*Postmortem không đổ lỗi: CSKH agent trả lỗi 25% trong 1 giờ (dữ liệu mô phỏng 30 ngày; mọi số dưới đây lấy từ `results/alerts.json` → `incidents.fast_burn` hoặc tính trực tiếp từ đó).*

- **Tóm tắt**: sự cố bắt đầu ở phút 7 800 của cửa sổ 30 ngày (= ngày 6, 10:00 theo giờ mô phỏng), tỉ lệ lỗi 25% kéo dài 60 phút. Alert `page-fast` bắn sau 34 phút.
- **Tác động**: tiêu **4,66% error budget** 30 ngày (≈ 0,0466 × 432 ≈ 20 phút budget) chỉ trong 1 giờ; khoảng 1/4 khách hỏi CSKH trong giờ đó nhận lỗi. Không có mất dữ liệu.
- **Timeline** (phút tính từ lúc bắt đầu):
  - +0: tỉ lệ lỗi tăng lên 25%. Cửa sổ 5 phút vượt 14,4 gần như ngay, nhưng cửa sổ 1 giờ chưa nên chưa page (đúng thiết kế, tránh page nhầm blip).
  - +34: cửa sổ 1 giờ vượt 14,4 → page `page-fast` (`page_delay_min` = 34). Giả định (mô phỏng không có người trực): on-call acknowledge trong 5 phút và làm theo runbook E2.
  - +60: sự cố kết thúc (`duration_min` = 60); cửa sổ 5 phút rơi dưới ngưỡng, alert tắt; theo dõi 30 phút rồi đóng.
- **Nguyên nhân gốc (giả định)**: `main-large` của provider bị lỗi một phần, trả `503` cho khoảng 1/4 request, giống kịch bản `chaos/errors`. Tỉ lệ lỗi 25% ở gateway cho thấy retry/fallback không che được lỗi lúc đó (chưa được bật). Với policy đã nộp, kịch bản `errors` 20% được retry đưa về success 1,0 với khuếch đại 1,29 (`results/chaos.json`).
- **Điều làm tốt**: alert nhiều cửa sổ bắt đúng sự cố mà không page nhầm trong cả tháng (`noise_pages` = 0, không page `blip`); cửa sổ 5 phút làm alert tắt ngay khi hết sự cố; log có `correlation_id`, `reason`, `model`, `attempts` nên phân loại lỗi provider hay tenant được ngay.
- **Cần cải thiện**: 34 phút từ lúc bắt đầu đến lúc page là quá lâu với một sự cố tiêu 4,66% budget chỉ trong 1 giờ: hơn nửa thiệt hại xảy ra trước khi có người biết. Không có tín hiệu từ phía provider (status page, tỉ lệ 503 theo model) để phát hiện sớm hơn. Retry/fallback chưa phải cấu hình mặc định được kiểm tra trên môi trường thật.
- **Action item**:

| Việc | Chủ sở hữu | Hạn |
|---|---|---|
| Thêm rule page burn 14,4 trên cửa sổ 30 phút / 3 phút để bắt sớm hơn (không dùng 2,5 vì `lab.py` đọc cửa sổ bằng `int()`, cắt thành 2), chạy lại `lab.py burn` để chứng minh vẫn không page `blip` | SRE on-call (Vinh) | 1 tuần |
| Bật mặc định retry 5xx + breaker + fallback (`submission/policy.py`), thêm chaos test `errors` vào CI | Gateway owner | 1 tuần |
| Dashboard tỉ lệ `provider_503` theo `gen_ai.request.model`, alert riêng khi fallback gánh > 20% | Observability owner | 2 tuần |
| Thỏa thuận với provider về thông báo sự cố và quota dự phòng | SRE lead | 1 tháng |

## Ghi chú dùng AI

Công cụ: Claude (Anthropic), gồm Claude Code.

- AI đưa tôi lệnh chạy để kiểm thử số đo, sau khi tôi đo, AI review và dựa trên số đo của tôi để gợi ý tôi viết kết quả dựa trên số đo, chỉnh sửa lại câu từ của tôi.
- AI đối chiếu số trong báo cáo với `results/`, chỉ ra chỗ sai để sửa, và xử lý lỗi CRLF làm lệch hash tệp frozen 



