# CLAUDE.md — ETL Budget Reconcile

> File gồm 3 phần:
> - **Phần 1 — Quy chuẩn ETL chung:** copy được nguyên văn sang repo khác.
> - **Phần 2 — Riêng cho `etl-budget-reconcile`:** phạm vi, dữ liệu ngân sách từ Google Sheets và các mart quảng cáo mà repo này đọc.
> - **Phần 3 — Nhật ký can thiệp của Claude:** nhật ký của repo này và danh sách tham chiếu từ `etl-facebook-ads`.
>
> Khi Phần 1 và Phần 2 mâu thuẫn, **Phần 2 được ưu tiên**.

---

# PHẦN 1 — QUY CHUẨN ETL CHUNG

## Ngôn ngữ

Giao tiếp với người dùng bằng **tiếng Việt**. Code, tên biến, docstring, log, commit message và `docs/` bằng tiếng Anh.

## Nguyên lý ETL pipeline

```
main (MODE cố định) ────────┐
                            ├─► dags (start_date, end_date) ─► extract ─► transform ─► load ─► plugins
backfill (ngày tự do) ──────┘
```

| Tầng | Trách nhiệm |
|---|---|
| `auth` | Xác thực. Chỉ dùng cho ETL cần xác thực riêng (vd. Google token generator); ETL khác để trống |
| `extract` | Làm việc trực tiếp với API: khởi tạo client, gọi API, đóng gói dữ liệu thành DataFrame |
| `transform` | Biến đổi dữ liệu theo tuỳ chỉnh |
| `load` | Gọi plugin để gửi dữ liệu đi |
| `dags` | Quản lý quy trình theo timeline: nhận `start_date`, `end_date` và các tham số liên quan, xử lý **tuần tự insights trước**, rồi **tổng hợp các ID phát sinh thay đổi** để lấy metadata tương ứng |
| `main` | Chạy DAG theo một số `MODE` cố định (`today`, `last3days`, …) |
| `backfill` | Chạy DAG tự do theo khoảng ngày bất kỳ |

## Quy ước chung

- Mỗi nguồn dữ liệu **một repo**; mỗi tài khoản (ad account, Page, …) **một Cloud Run Job**, chạy định kỳ bằng Cloud Scheduler.
- **Không tạo file utils / helper / file `.py` phụ.** Mỗi hàm extract **tự khởi tạo** client và **tự xử lý lỗi** ngay trong thân hàm; `main.py` / backfill tự gọi Secret Manager; DAG tự viết vòng retry và chuỗi direction. Chấp nhận lặp code để mỗi file đọc độc lập được.
- Load luôn **UPSERT idempotent**.
- Lỗi mang cờ `retryable`; chỉ lỗi `retryable=True` được retry, vòng retry viết trực tiếp trong DAG.
- Token không bao giờ được in ra log.
- Unit test không gọi API thật.

## Naming Convention

Tên gọi dùng để **mô tả behavior của code**: đọc tên là biết code làm gì, không cần mở thân hàm.

| Đối tượng | Quy tắc | Ví dụ đúng | Ví dụ sai |
|---|---|---|---|
| Function | Các từ phân tách bằng dấu gạch dưới (underscore), **đúng 3 từ** | `extract_page_insights` | `extractPageInsights`, `extract_insights` |
| Class | **TitleCase** viết liền, không dấu cách, không gạch dưới | `InternalGoogleBigqueryLoader` | `internalGoogleBigqueryLoader`, `Google_Bigquery_Loader` |

## Văn phong code Python

### Điểm chính

1. **Bố cục file:** mở đầu bằng khối `ROOT_FOLDER_LOCATION` + `sys.path.append`; import chia nhóm stdlib → thư viện ngoài → module nội bộ; import nhiều tên thì mỗi tên một dòng trong ngoặc; biến môi trường đọc ở đầu module thành hằng viết hoa.
2. **Một file một hàm public**, tên file trùng tên hàm (`{extract|transform|load}_{entity}.py`, `_dags_{entity}.py`, `dags_{source}.py`). **Không helper / utils / hàm phụ** — chấp nhận lặp code để mỗi file đọc độc lập được.
3. **Trình bày thoáng:** mỗi câu lệnh cách nhau một dòng trống; tham số hàm, list, dict, set viết **mỗi phần tử một dòng** kèm dấu phẩy cuối; chuỗi dùng nháy kép.
4. **Docstring cố định cho cả Function lẫn Class:** tiêu đề → `---` → `Principles:` **đúng 5 ý** rất ngắn gọn → `---` → `Returns:`.
5. **Log bằng `print`** (không `logging`), dạng `{emoji} [{TAG}] {câu}`; emoji có nghĩa cố định: 🔄 bắt đầu bước (`Trigger to …`), 🔍 khởi tạo client / gọi API / đọc secret, ✅ thành công (`Successfully …`), ⚠️ lỗi được retry hoặc dữ liệu rỗng, ❌ lỗi dừng job.
6. **Câu log:** lỗi theo mẫu `Failed to … due to … then …`; câu đang chạy kết thúc `...`, câu hoàn tất kết thúc `.`; chuỗi tách nhiều dòng, mỗi dòng f-string **bắt đầu bằng biến**; số đếm ghi `row(s)`, `{x}/{y}`.
7. **Extract:** hai khối có comment tiêu đề (`# Initialize … client`, `# Make … API call for …`), **tự khởi tạo client trong hàm**; xử lý lỗi theo thứ tự cố định token hết hạn → retryable → non-retryable → unknown; lỗi tạo bằng `error.retryable = …` rồi `raise error from e`.
8. **Transform:** mở đầu bằng khối kiểm tra cột `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` kèm log shape, rồi `df = df.copy()`.
9. **DAG:** hằng cấu hình viết hoa **ngay trong hàm** (`DAGS_*_ATTEMPTS`); vòng retry viết tay `for attempt in range(1, N + 1)`; mốc comment `# Extract` / `# Transform` / `# Load` thụt lùi về mức 8 khoảng trắng; chuỗi bảng đích trong biến `_…_direction`.
10. **Entrypoint:** kiểm tra env bằng `if not all([...])`, tự đọc Secret Manager, kết thúc bằng khối `# Entrypoint` + `try/except` + `traceback.print_exc()` + `sys.exit(1)`.

Chi tiết và code mẫu cho từng điểm ở các mục dưới.

### Bố cục file

- Mỗi file mở đầu bằng khối path cố định, rồi import theo thứ tự **stdlib → thư viện ngoài → module nội bộ**, mỗi nhóm cách một dòng trống:
  ```python
  import os
  import sys
  from pathlib import Path
  ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]   # [0] cho file ở root, [1] cho file trong thư mục con
  sys.path.append(str(ROOT_FOLDER_LOCATION))

  from datetime import (
      datetime,
      timedelta
  )
  import pandas as pd

  from facebook_business.api import FacebookAdsApi
  ```
- Import nhiều tên từ một module dùng ngoặc, **mỗi tên một dòng**.
- Biến môi trường đọc ở **đầu module** thành hằng số viết hoa: `COMPANY = os.getenv("COMPANY")`.
- **Một file = một hàm public**, tên file trùng tên hàm: `{extract|transform|load}_{entity}.py`. DAG con là `_dags_{entity}.py`, DAG tổng là `dags_{source}.py`. Không có hàm private / hằng module phụ.
- Giữa các hàm top-level chỉ **một dòng trống**.
- Dùng `print`, **không dùng `logging`**.

### Chữ ký hàm & docstring

- Tham số **mỗi cái một dòng**, có type hint, dấu phẩy cuối; có kiểu trả về (`-> pd.DataFrame`, `-> str`).
- DAG và load dùng **keyword-only** (`*,`); extract và transform nhận tham số thường.
- Docstring theo mục **Docstring** ngay dưới.

### Docstring (áp dụng cho cả Function lẫn Class)

- Phần mô tả (Description) nằm giữa cặp `"""` và `"""`, thụt lề theo khuôn: nhãn `Principles:` / `Returns:` ngang lề docstring, nội dung bên trong thụt thêm một tab (4 khoảng trắng).
- Thứ tự cố định: tiêu đề → `---` → **bắt đầu bằng `Principles:`** → `---` → **kết thúc bằng `Returns:`**.
- **Đúng 5 Principle**, đánh số theo thứ tự chạy, mô tả nguyên tắc hoạt động **rất ngắn gọn**: mở đầu bằng động từ nguyên mẫu, khoảng 3 đến 6 từ, không giải thích lý do, không dấu chấm cuối.
- `Returns:` của function ghi kiểu trả về, hoặc `None`; của class ghi kết quả của method public.
- Với class, Principles là mục lục của method public; method nội bộ (bắt đầu bằng `_`) không cần docstring riêng.
- Kiểm tra chính tả tiếng Anh trong docstring, comment và log.

  ```python
  class InternalGoogleBigqueryLoader:
      """
      Internal Google BigQuery Loader
      ---
      Principles:
          1. Initialize BigQuery client
          2. Check dataset existence
          3. Check table existence
          4. Resolve INSERT/UPSERT conflict
          5. Write data into table
      ---
      Returns:
          None
      """
  ```

  Hàm có giá trị trả về:

  ```python
      Returns:
          1. pandas.DataFrame:
              Flattened Facebook Page insights records
  ```

### Cách dòng

- **Mỗi câu lệnh cách nhau một dòng trống.**
- **Sau dòng mở khối có một dòng trống**: `if`, `elif`, `else`, `for`, `while`, `try`, `except`, `finally`, `with`. Riêng docstring nằm ngay dưới `def` / `class`.
- **Không cách dòng** giữa các import cùng nhóm, các hằng ở đầu file, và các phần tử trong list, dict, tham số.
- Comment tiêu đề có dòng trống phía trên, code nằm ngay phía dưới. Không để khoảng trắng thừa cuối dòng.

### Thụt lề

- Mỗi cấp **4 khoảng trắng**.
- Lời gọi và chữ ký hàm nhiều dòng: dấu `(` cuối dòng đầu, nội dung thụt một cấp, dấu `)` đứng riêng và thẳng lề với dòng đầu.
- Lời gọi ngắn giữ một dòng, vd. `time.sleep(wait_to_retry)`.
- Comment khối lớn (`# ETL for ...`) thụt 4. Comment bước con trong ETL / DAG (`# Extract`, `# Transform`, `# Load`, loại lỗi API) thụt **8**, kể cả khi code nằm sâu hơn.

### Print

- **Đi theo cặp:** một câu trước khi làm, một câu sau khi xong.
- Cấu trúc `{emoji} [{TAG}] {câu tiếng Anh}`. TAG theo tầng: `MAIN`, `BACKFILL`, `DAGS`, `EXTRACT`, `TRANSFORM`, `LOADER`, `PLUGIN`, `DBT`.

  | Tình huống | Emoji | Mẫu câu | Kết thúc |
  |---|---|---|---|
  | Bắt đầu một bước | 🔄 | `Trigger to ...` | `...` |
  | Khởi tạo, gọi API, truy vấn | 🔍 | `Extracting ...` (V-ing) | `...` |
  | Thành công | ✅ | `Successfully` + động từ quá khứ | `.` |
  | Rỗng, bỏ qua, sẽ thử lại | ⚠️ | `Failed to ... due to ... then ...` | `.` |

- Dòng đầu là **chuỗi thường** (không `f`), mỗi dòng sau là f-string **bắt đầu bằng một biến**. Tỉ lệ `{x}/{y}` tính là một biến.
- Số lượng ghi `row(s)`, `attempt(s)`, `{x}/{y}`. **Không in token.**

### Raise lỗi

- Câu lỗi: `❌ [{TAG}] Failed to {việc} due to {nguyên nhân} then {hệ quả}.` Phần `then` có thể bỏ. Lỗi được thử lại dùng ⚠️.

  | Loại | Khi nào |
  |---|---|
  | `EnvironmentError` | Thiếu biến môi trường |
  | `ValueError` | Sai đầu vào: thiếu cột, sai ngày, sai mode |
  | `TypeError` | Lệch kiểu dữ liệu |
  | `RuntimeError` | Lỗi khi chạy: API, BigQuery, Secret Manager, dbt |

- Lỗi dừng job thì `raise`. Trường hợp bỏ qua được thì print ⚠️ rồi `return` / `break`.
- Trong `except` luôn `raise ... from e`; in lỗi gốc bằng `{e}`, không dùng `{str(e)}`.
- Extract gắn cờ `error.retryable` rồi `raise error from e`; DAG đọc cờ này để quyết định thử lại.
- Không print lại câu sắp raise. Chỉ entrypoint in traceback và `sys.exit(1)`.

  ```python
      # Initialize Google BigQuery client
      try:

          print(
              "🔍 [PLUGIN] Initializing Google BigQuery client for project "
              f"{project}..."
          )

          self.client = bigquery.Client(project=project)

          print(
              "✅ [PLUGIN] Successfully initialized Google BigQuery client for project "
              f"{project}."
          )

      except Exception as e:

          raise RuntimeError(
              "❌ [PLUGIN] Failed to initialize Google BigQuery client for project "
              f"{project} due to "
              f"{e}."
          ) from e
  ```

### Extract

- Hai khối, mỗi khối có comment tiêu đề: `# Initialize {Source} ... client` và `# Make {Source} ... API call for ...`.
- Khối init bọc `try/except`; lỗi init luôn `retryable = False`.
- `fields` / `params` khai báo thành biến list/dict, **mỗi phần tử một dòng**, ngay trước lời gọi API.
- Xử lý lỗi API theo đúng thứ tự, mỗi nhánh có comment: `# Expired token` → `# Retryable API error` (HTTP ≥ 500 hoặc mã throttling, tập mã viết mỗi số một dòng) → `# Non-retryable API error` → `except Exception` với comment `# Unknown non-retryable error`. Mã lỗi cụ thể của từng API ghi ở Phần 2.
- Lỗi được tạo rồi gắn cờ trước khi raise:
  ```python
  error = RuntimeError("... then this request is eligible to retry.")

  error.retryable = True

  raise error from e
  ```
- Response API → `rows: list[dict]` → `pd.DataFrame(rows)`; log `Successfully extracted ... with {len(df)} row(s)`.

### Transform

- Mở đầu bằng khối validate cố định: log `Validating column(s) ...`, `if df.empty: raise ValueError(...)`, rồi `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` (set, mỗi phần tử một dòng), log shape và số cột, `raise ValueError` nếu thiếu cột.
- `df = df.copy()` trước khi sửa; ép kiểu bằng `pd.to_numeric(..., errors="coerce").fillna(0)`; ngày → `date`, `year`, `month` (`%Y-%m`).
- Bỏ cột thô bằng `df.drop(columns=[...], errors="ignore")`. Kết thúc bằng log `Successfully transformed ... with {len(df)} row(s).`

### Load

- Khuôn cố định: kiểm tra `df.empty` → log `⚠️ ... loading will be suspended.` rồi `return`; log `🔄 [LOADER] Loading ...`; gọi `InternalGoogleBigqueryLoader().load(df=, direction=, mode="upsert", keys=[...], partition={...}, cluster=[...])`.

### DAG

- Hằng số cấu hình viết hoa **ngay trong hàm**: `DAGS_INSIGHTS_ATTEMPTS = 3`, `DAGS_INSIGHTS_COOLDOWN = 60`.
- Mỗi entity là một khối `# ETL for {Source} ... {entity}`, bên trong có các mốc comment `# Extract`, `# Transform`, `# Load` (thụt lề **lùi về mức 8 khoảng trắng** dù code nằm sâu hơn).
- Vòng retry viết tay: `for attempt in range(1, N + 1)` → `try` → `except` đọc `getattr(e, "retryable", False)` → raise khi không retry được hoặc hết lượt → `wait_to_retry = 60 + (attempt - 1) * 30` → `time.sleep`.
- Với danh sách ID: `remaining_*_ids` / `failed_*_ids` / `total_*_ids: set[str]`, gom kết quả vào `dfs_*` rồi `pd.concat(..., ignore_index=True)`.
- Chuỗi đích BigQuery là biến bắt đầu bằng gạch dưới, ghép bằng nhiều f-string:
  ```python
  _page_insights_direction = (
      f"{PROJECT}."
      f"{COMPANY}_dataset_facebook_social_raw."
      f"{COMPANY}_table_facebook_social_{DEPARTMENT}_{ACCOUNT}_page_insights"
  )
  ```
- DAG tổng chạy các DAG con bằng `ThreadPoolExecutor` + `future.result()`.

### Entrypoint (`main.py`, backfill)

- Kiểm tra env bằng `if not all([...]): raise EnvironmentError("❌ [MAIN] ...")`.
- Thứ tự: resolve khoảng ngày (MODE hoặc argparse) → init Secret Manager → đọc từng secret (mỗi secret một khối `secret_*_id` / `secret_*_name` / `try`) → `# Execute DAGS`.
- Cuối file:
  ```python
      # Entrypoint
  if __name__ == "__main__":

      try:

          main()

      except Exception:

          print("❌ [MAIN] Failed to execute ... due to...")

          traceback.print_exc()

          sys.exit(1)
  ```

### Plugin (class)

- Tên class theo mục **Naming Convention**; method public `load`, method nội bộ `_init_client`, `_check_*`, `_create_*`, `_handle_*`, `_write_*`.
- Các phần đánh số bằng comment `# 1.1. Initialize`, `# 1.2. Loader`, `# 1.3. Workflow`, `    # 1.3.1. ...`.

### Chuỗi, biến và tập hợp

- Chuỗi luôn dùng nháy kép; list/dict/set nhiều phần tử viết **mỗi phần tử một dòng** kèm dấu phẩy cuối.
- Tên biến tả rõ nghĩa và dài (`ad_insights_session`, `df_campaign_metadatas`, `secret_token_response`), ID luôn kiểu `str`.
- Chấp nhận lặp code giữa các file để mỗi file đọc độc lập được — **không gom helper**.

## Git, versioning & commit

### Branch

- Mỗi major version có một branch phát triển `branch_{X}x`. Không commit thẳng lên `main`.
- `main` = production; chỉ nhận code đã ổn định từ `branch_{X}x`.

### Versioning `X.Y.Z` (bắt đầu từ `1.0.0`)

| Phần | Tăng khi | Ví dụ | Reset |
|---|---|---|---|
| `X` (major) | Thay đổi **lớn về kiến trúc**: đổi cấu trúc raw/mart, đổi data contract với SaaS, đổi cơ chế auth/orchestration | `1.4.2 → 2.0.0` | `Y = 0`, `Z = 0`, mở branch mới `branch_{X}x` |
| `Y` (minor) | Thay đổi **vừa về tính năng**: thêm entity/metric/mart, thêm MODE, thêm bước DAG | `1.4.2 → 1.5.0` | `Z = 0` |
| `Z` (hotfix) | **Bản vá (hotfix)**: sửa lỗi nhỏ, không đổi tính năng | `1.4.2 → 1.4.3` | – |

- Bản phát hành chỉ tăng `Z` (`Z + 1`) gọi là **bản vá (hotfix)**.
- Nguồn version duy nhất: tag image trong `cloudbuild.yaml` (`_IMAGE: .../{repo}/vX.Y.Z`).
- Khi phát hành lên `main`: cập nhật `cloudbuild.yaml` và gắn git tag `vX.Y.Z`.

### Commit message

- **Đúng một câu tiếng Anh hoàn chỉnh**, **bắt đầu bằng động từ ở thì quá khứ** (Added, Updated, Fixed, Refactored, Removed, Renamed, Moved…).
- **Không dùng bất kỳ dấu câu nào**: không dấu phẩy, chấm, chấm phẩy, hai chấm, gạch nối, ngoặc, không có dấu chấm cuối câu. Không dùng tiền tố kiểu `feat:` / `fix:`.
- Nối các ý bằng từ nối như `and`, `with`, `for`, `to`, `in`, `from`.
- Không viết tên file có dấu chấm (vd. `dbt_project.yml`) — mô tả bằng chữ (vd. `dbt project config`).
- Một commit = một thay đổi có ý nghĩa; nếu câu cần quá nhiều `and` thì tách commit.
- **Không thêm bất kỳ dòng trailer nào** (kể cả `Co-Authored-By` ghi credit Claude) — message chỉ gồm đúng một câu.

Ví dụ đúng:

```
Added page insights extraction with metric fallback for deprecated metrics
Fixed duplicated post snapshots when post insights retry failed post ids
Updated dbt marts to expose followers count and engagement rate for SaaS dashboard
```

Ví dụ sai:

```
feat: add page insights            # tiền tố + không phải thì quá khứ
Added page insights, post insights # dấu phẩy
Fixed bug.                         # dấu chấm + không đủ ý
Add retry logic                    # không phải thì quá khứ
```

---

# PHẦN 2 — RIÊNG CHO `etl-budget-reconcile`

## 1. Mục tiêu

Đọc ngân sách quảng cáo theo tháng từ Google Sheets, ghi raw vào BigQuery, rồi dùng dbt đối soát (recon) ngân sách với chi tiêu ở các mart cấp campaign của các repo ETL quảng cáo, ra một bảng mart gán trạng thái cho từng khoản ngân sách.

## 2. Vị trí trong hệ thống

```
Google Sheets (ngân sách, nhập tay) ─► etl-budget-reconcile ─► BigQuery raw ─┐
                                       (main / backfill)                     │
                                                                             ├─► dbt ─► BigQuery mart recon ─► bên đọc (chưa kiểm chứng)
etl-facebook-ads ─► ..._facebook_all_all_campaign_performance ───────────────┤
etl_google_ads   ─► ..._google_all_all_campaign_performance   ───────────────┤
etl_tiktok_ads   ─► ..._tiktok_all_all_campaign_performance   ───────────────┘
```

- Repo này là **bên đọc** mart của các repo quảng cáo, nên **phụ thuộc data contract** của chúng (xem mục 7, phần Phụ thuộc mart quảng cáo). Repo quảng cáo đổi tên, xoá, đổi kiểu hay đổi nghĩa các cột repo này dùng thì phải sửa đồng thời repo này.
- Repo này không gọi, không điều khiển các ETL quảng cáo và không sửa mart của chúng. Lỗi nằm ở mart của repo khác thì ghi vào mục 10 kèm tên repo.
- Bảng mart recon là data contract với bên đọc nó: đổi tên / xoá cột, đổi grain, đổi kiểu hay đổi nghĩa trạng thái là thay đổi major. Bên đọc hiện chưa kiểm chứng (mục 10).

## 3. Trong phạm vi / Ngoài phạm vi

| Trong phạm vi | Ngoài phạm vi |
|---|---|
| Đọc tab ngân sách theo tháng từ Google Sheets | Lấy chi tiêu từ API quảng cáo (thuộc các repo `etl-*-ads`) |
| Chuẩn hoá số tiền, ngày, tính `actual_budget` và các cột nhóm | Sửa mart hay data contract của repo quảng cáo |
| dbt đối soát ngân sách với chi tiêu cấp campaign, gán `status` | Ghi ngược kết quả vào Google Sheets (code chỉ có quyền đọc) |

## 4. Cấu trúc repo

```
main.py                    # Entrypoint production, chạy theo MODE (thismonth / lastmonth)
backfill/
  backfill_budget_reconcile.py   # Chạy tay theo --input_month YYYY-MM
dags/
  dags_budget_reconcile.py       # Extract → transform → load một tab tháng, rồi dbt build
etl/                       # extract_ / transform_ / load_budget_allocation.py
plugins/google_bigquery.py # Loader BigQuery dùng chung, giống hệt bản của 3 repo quảng cáo (T01)
dbt/
  run.py                         # Gọi `dbt build` bằng subprocess
  dbt_project.yml, profiles.yml  # Cấu hình dbt, vars lấy từ env; profiles ghi cứng project (K01)
  models/stg                     # Ephemeral: union bảng raw ngân sách; union mart chi tiêu
  models/int                     # Ephemeral: FULL OUTER JOIN ngân sách với chi tiêu, gán status
  models/mart                    # Bảng mart recon
auth/                      # Chỉ có __init__.py; OAuth client desktop cho máy local đặt ở đây, bị gitignore và dockerignore
docs/                      # Hướng dẫn theo tầng (code là chuẩn khi lệch)
requirements/base.in       # Dependency ghim == (L01); base.txt bị gitignore
Dockerfile                 # Python 3.13, chạy pip-compile mỗi lần build
.dockerignore              # Dùng chung với 3 repo quảng cáo (L02)
cloudbuild.yaml            # Chỉ build và push image, không deploy Job
```

- Luôn chạy từ thư mục gốc: `dbt/run.py` dùng `cwd="dbt"`, backfill chạy bằng `python -m backfill.backfill_budget_reconcile`.
- Thư mục `dbt/` che package `dbt` của dbt-core: chỉ gọi dbt qua CLI, không import dbt-core trong Python.

## 5. Luồng DAG

`dags_budget_reconcile` chạy **tuần tự** cho một tab tháng:

| Bước | Việc | Retry |
|---|---|---|
| 1. Extract | Đọc cả tab `m{MM}{YYYY}` thành DataFrame chuỗi | 3 lần, chờ 60 rồi 90 giây, chỉ lỗi `retryable=True` |
| 2. Transform | Kiểm tra cột, chuẩn hoá số và ngày, tính cột dẫn xuất | Không |
| 3. Load | UPSERT theo `month` vào bảng raw của tháng | Không |
| 4. dbt | `dbt build --select tag:mart,tag:recon` (giao của hai tag, tức `mart_recon_spend`) | Không |

- Tab rỗng: extract trả DataFrame rỗng, transform `raise ValueError`, job dừng trước load và dbt (khối `df.empty` của load không bao giờ chạy tới).
- Mỗi lần chạy, dbt dựng lại **toàn bộ** mart recon từ mọi bảng raw ngân sách và mọi mart chi tiêu đang có, không chỉ tháng vừa nạp.
- Không có bước nào chờ hay kiểm tra độ mới của mart quảng cáo: recon đọc trạng thái của mart lúc dbt chạy.

## 6. Quy ước riêng

- **Env:** `PROJECT`, `COMPANY`, `DEPARTMENT`, `ACCOUNT`; `main.py` cần thêm `MODE`. Ở repo này `DEPARTMENT` / `ACCOUNT` định danh **một file ngân sách** (một spreadsheet), không phải tài khoản quảng cáo.
- **Tên hàm entrypoint:** `main()` và `backfill()` được miễn quy tắc 3 từ.
- **MODE** (giờ `Asia/Ho_Chi_Minh`):

  | MODE | Tháng |
  |---|---|
  | `thismonth` | Tháng hiện tại |
  | `lastmonth` | Tháng trước |

  Tháng được đổi thành tên tab `m{MM}{YYYY}`; backfill nhận `--input_month YYYY-MM`.
- **Secret:** `{COMPANY}_secret_{DEPARTMENT}_budget_account_id_{ACCOUNT}`, bản `latest`, chứa `spreadsheet_id`.
- **Raw:** `{PROJECT}.{COMPANY}_dataset_recon_api_raw.{COMPANY}_table_budget_{DEPARTMENT}_{ACCOUNT}_allocation_m{MM}{YYYY}`, **mỗi tháng một bảng**, không partition, cluster `month`.
- **Mart:** `{COMPANY}_dataset_recon_api_mart.{COMPANY}_table_recon_all_all_recon_spend`, gộp mọi file ngân sách và mọi tháng, **dựng lại toàn bộ** mỗi lần chạy.
- **Project của dbt (chủ ý, không sửa, K01):** `dbt/profiles.yml` ghi cứng project giống cả 3 repo quảng cáo; ETL ghi raw vào `PROJECT`. Hai giá trị phải trùng nhau.
- **Vùng BigQuery:** `asia-southeast1`. dbt đọc `region-asia-southeast1.INFORMATION_SCHEMA`, cần quyền `roles/bigquery.metadataViewer`.
- **Thời gian:** `month` lấy từ cột trong sheet, phải đúng `YYYY-MM` và trùng tháng của tab; `start_date` / `end_date` phải nằm trong tháng đó (L07); `year` suy từ `month`. `total_passed_time` tính theo ngày hiện tại giờ ICT **lúc nạp** và không được cập nhật lại cho các tháng khác; `status` trong dbt dùng `current_date()` (UTC của BigQuery).

## 7. Bảng dữ liệu

UPSERT = DELETE theo khoá `month` rồi `WRITE_APPEND`, không nằm trong một transaction (cách hoạt động của plugin dùng chung). Schema raw suy từ DataFrame lúc tạo bảng tháng. Ngân sách được coi là **số nguyên VND**: transform chỉ nhận số nguyên trơn hoặc có dấu `,` / `.` hàng nghìn đúng nhóm 3 chữ số (L05), số lẻ hay dấu sai chỗ thì `raise ValueError`; sheet không có cột đơn vị tiền (chưa kiểm chứng, mục 10).

### Sheet ngân sách (người dùng cho phép đọc, chỉ đọc, ngày 2026-12-18)

Kết luận về cấu trúc của file ngân sách marketing đang dùng; không ghi ID file và số liệu thật.

- **Tab:** `m012026` đến `m122026` (mỗi tháng một tab, đúng quy ước `m{MM}{YYYY}`) và tab `Taxonomy`. Không có ô gộp, không có tab ẩn. Tên file có dạng `...budget-marketing-main`, có thể ứng với `DEPARTMENT=marketing`, `ACCOUNT=main` (chưa kiểm chứng).
- **Locale `en_US`, múi giờ `Asia/Bangkok` (UTC+7).** Tiền ghi dạng `5,000,000` (dấu `,` hàng nghìn, không số lẻ, không ký hiệu tiền); cột điều chỉnh có số âm; nhiều ô tiền để trống. Ngày ghi dạng ISO `YYYY-MM-DD`; `month` ghi `YYYY-MM` đúng tháng của tab. Code hiện đọc đúng các định dạng này.
- **Header:** từ `m042026` đến `m122026` đúng 16 cột bắt buộc. `m022026`, `m032026` chỉ có 15 cột, **thiếu `optimization`**. `m012026` dùng bộ tên cột cũ (tiền tố `raw_`, vd. `raw_budget_group`, `raw_date_month`), nhãn theo bộ mã viết tắt khác `KIDS` / `NAT` và tiền ghi không có dấu phân cách. Code hiện tại dừng ở transform với cả 3 tab này. **Người dùng chốt (2026-12-18): tháng 1–3 cần đối soát, sửa trên sheet (lỗi dữ liệu, không phải lỗi code), code giữ nguyên.** Người dùng báo đã sửa; Claude chưa đọc lại sheet để kiểm chứng. Điều kiện một tab chạy được và khớp chi tiêu: đủ 16 tên cột chuẩn; nhãn theo `Taxonomy` và trùng nhãn trong tên campaign của tháng đó; `track` / `pillar` / `group` không trống; `month` `YYYY-MM`, ngày `YYYY-MM-DD` trong tháng, kết thúc không trước bắt đầu; không hai dòng trùng 11 khoá.
- **Dữ liệu nhập tay (đọc trọn `m122026`, xem mẫu `m012026`, `m022026`):** không có dòng tổng, không có dòng trống xen giữa; nhiều dòng bỏ trống các ô cuối (code đã bù ô rỗng); có dòng ngân sách bằng 0 và đợt một ngày (`start_date = end_date`). Soát tay `m122026` ngày 2026-12-18 không thấy dòng trùng 11 khoá, nhưng **ngày 2026-12-19 tab có 2 nhóm trùng** do dòng nhập thêm: dòng 154 và 156 (`38. CTKM Aptamil T12`, Facebook Reach CPR, mỗi dòng 5 triệu, trùng cả `details` và ngày), dòng 173 và 175 (`51. CTKM Nan T12`, Facebook Reach CPR, 28 triệu và 20 triệu). Người dùng phát hiện trên dashboard: Facebook chi 9.999.338 nhưng recon hiện 19.998.676 cho Aptamil Reach. Các tháng khác chưa kiểm.
- **Cột `month` và ngày (đọc `m042026`–`m122026`, 2026-12-18):** mọi dòng có `month` đúng tháng của tab và dạng `YYYY-MM`, ngày dạng ISO nằm trong tháng, không có đợt vắt qua hai tháng. Có **6 dòng `end_date` trước `start_date`**: `m062026` dòng 149, 150; `m082026` dòng 230; `m102026` dòng 106, 107, 108 (cùng `m032026` dòng 145 đã sửa trên sheet theo người dùng). Từ L06, chạy hoặc backfill các tháng 6, 8, 10 dừng ở transform cho tới khi người dùng sửa các ô này trên sheet.
- **Tab `Taxonomy`:** danh mục nhãn chuẩn cho `budget_group`, `region`, `category_level_1`, `platform`, `objective`, `optimization`. Code hiện không đọc tab này. Theo người dùng (2026-12-18), sheet dùng **dropdown** để khoá lựa chọn nên ít lỗi nhập nhãn (chưa kiểm chứng cột nào có dropdown, nhất là `track`, `pillar`, `group`).

### Raw (mỗi tháng một bảng)

| Nhóm | Cột | Kiểu suy ra |
|---|---|---|
| Từ sheet (bắt buộc, 16 cột) | `budget_group`, `category_level_1`, `region`, `details`, `track`, `pillar`, `group`, `month`, `start_date`, `end_date`, `platform`, `objective`, `optimization`, `initial_budget`, `adjusted_budget`, `additional_budget` | Chiều STRING; tiền INT64; ngày DATE |
| Tính thêm | `actual_budget` = initial + adjusted + additional; `grouped_{marketing,supplier,store,ecommerce,recruitment,customer,festival}_budget` theo `budget_group` = `KIDS`, `SUP`, `STORE`, `ECOM`, `HR`, `CS`, `FES`; `year`; `total_effective_time`, `total_passed_time` (ngày) | INT64 |
| Cột thừa của sheet | Đi thẳng vào raw | Suy theo giá trị |

- **Grain:** mỗi dòng sheet là một khoản ngân sách; code không gộp, không khử trùng, không có khoá duy nhất.
- Department và account chỉ nằm trong **tên bảng**; `stg_budget_allocation` không đưa chúng thành cột.

### Mart recon

| | `..._table_recon_all_all_recon_spend` |
|---|---|
| Model | `mart_recon_spend` (`select *` từ `int_recon_spend`) |
| Grain | **Một dòng cho mỗi bộ 11 chiều** (L08): ngân sách được gộp theo khoá trước khi join (cộng tiền, nối `details` khác nhau bằng ` \| `, `start_date` sớm nhất, `end_date` muộn nhất, `total_effective_time` tính lại, `total_passed_time` lớn nhất), chi tiêu vốn đã gộp theo khoá. Gồm khoá có cả hai phía, khoá chỉ có ngân sách, khoá chỉ có chi tiêu. Muốn theo dõi riêng từng campaign / đợt thì đặt nhãn khác nhau trong tên campaign và trên sheet |
| Cluster | `budget_group`, `category_level_1`, `track`; không partition |
| Chiều (khoá join) | `budget_group`, `region`, `category_level_1`, `optimization`, `track`, `pillar`, `group`, `platform`, `objective`, `month`, `year` |
| Ngân sách | `details`, `initial_budget`, `adjusted_budget`, `additional_budget`, `actual_budget`, 7 cột `grouped_*_budget`, `start_date`, `end_date`, `total_effective_time`, `total_passed_time` |
| Chi tiêu | `spend` (FLOAT64 khi đọc được mart nguồn, L03), `objective_status` (`active` nếu có campaign `🟢`) |
| Trạng thái | `status` |

`status` lấy nhánh **đầu tiên** khớp, ngưỡng viết cứng trong `int_recon_spend.sql`:

| Thứ tự | Điều kiện (tỷ lệ = `spend / actual_budget`) | `status` |
|---|---|---|
| 1–2 | Có chi tiêu, `actual_budget = 0` | `🔴 Spend without Budget` (active) / `⚪ Spend without Budget` |
| 3 | `actual_budget = 0` | `🚫 No Budget` |
| 4 | Hôm nay < `start_date` | `🕓 Not Yet Started` |
| 5–6 | Chưa có chi tiêu, chưa có campaign: ≤ 3 ngày từ `start_date` / > 3 ngày và còn trong kỳ | `⚪ Not Set` / `⚠️ Delayed` |
| 7 | Quá `end_date`, chi tiêu bằng 0 | `🔒 Ended without Spend` |
| 8–9 | Tỷ lệ ≥ 1,01 | `🔴 Over Budget` (active) / `⚪ Over Budget` |
| 10 | 0,99 < tỷ lệ < 1,01 | `🔵 Completed` |
| 11 | Active, tỷ lệ 0,95–0,99 | `🟢 Near Completion` |
| 12–13 | Active, tỷ lệ < 0,95, lệch so với tỷ lệ thời gian đã qua quá 0,3 | `📉 Low Spend` / `📈 High Spend` |
| 14–15 | Có chi tiêu, tỷ lệ < 0,99: không active / active | `⚪ Off` / `🟢 In Progress` |
| 16 | Còn lại | `❓ Unrecognized` |

### Phụ thuộc mart quảng cáo (data contract đầu vào)

`stg_ads_spend` tìm trong `region-asia-southeast1.INFORMATION_SCHEMA.TABLES` mọi bảng `%_all_all_campaign_performance` thuộc dataset `{company}_dataset_%_api_mart` (trừ dataset có `recon`), `UNION ALL` theo **tên cột**, lọc `spend > 0`, rồi `sum(spend)` theo 11 chiều. Repo quảng cáo mới theo cùng quy ước tên sẽ tự được đưa vào; mart nào thiếu một cột đang dùng thì dbt gãy; mart không tồn tại lúc chạy thì bị bỏ qua mà không báo lỗi.

| Nguồn (repo) | Bảng | Grain | Cột đang dùng và kiểu mong đợi | Khoá join |
|---|---|---|---|---|
| `etl-facebook-ads` | `{company}_dataset_facebook_api_mart.{company}_table_facebook_all_all_campaign_performance` | ngày × campaign | `platform`, `budget_group`, `region`, `category_level_1`, `optimization`, `track`, `pillar`, `group`, `objective` (STRING); `month` (STRING `YYYY-MM`); `year` (INT64, chưa kiểm chứng trên BigQuery); `spend` (FLOAT64); `campaign_status` (STRING, `🟢` = ACTIVE) | 11 chiều sau khi `sum(spend)` |
| `etl_google_ads` | `{company}_dataset_google_api_mart.{company}_table_google_all_all_campaign_performance` | ngày × campaign | Như trên; `🟢` = ENABLED | Như trên |
| `etl_tiktok_ads` | `{company}_dataset_tiktok_api_mart.{company}_table_tiktok_all_all_campaign_performance` | ngày × campaign | Như trên; `🟢` = ENABLE hoặc AUDIT | Như trên |

Cột có ở nguồn nhưng repo này **chưa dùng**: `currency` (cả 3 repo; hiện đều VND), `time_zone` (Facebook, Google; **TikTok không có**, tài khoản TikTok là `Asia/Jakarta` theo CLAUDE.md của repo đó). `month` / `year` ở cả 3 repo tính theo **múi giờ tài khoản quảng cáo**, không quy đổi sang giờ Việt Nam.

Lưu ý từ data contract của `etl-facebook-ads` (Phần 2 mục 7 của repo đó):

- **Không cộng `spend` của mart campaign với mart creative**: repo này chỉ đọc mart campaign (đúng).
- **`result` phụ thuộc `result_type`**: repo này không đọc `result`.
- **Mart được dựng lại toàn bộ mỗi lần chạy**: recon có thể đọc đúng lúc mart đang dựng, hoặc sau khi dataset bị dựng lại mà chưa backfill (bản v2.1.0 đã dựng lại dataset Facebook từ đầu), khi đó chi tiêu Facebook của các tháng chưa backfill là NULL.
- **`result` đổi sang INT64 (L11 của repo đó)**: không ảnh hưởng vì repo này không đọc `result`.
- **Bản v2.1.0 (L13, L14 của repo đó):** `spend` luôn FLOAT64, thêm `currency` sau `spend`, thêm `time_zone` sau `year`. Không cộng `spend` khác `currency`, không so số liệu theo ngày giữa các `time_zone` khác nhau.

`etl_google_ads` (L11, L13, bản v2.1.0) và `etl_tiktok_ads` (L14) có cùng thay đổi về `spend` FLOAT64 và `currency`; Google thêm `time_zone`. CLAUDE.md của `etl_google_ads` ghi rõ các cột repo này dùng phải giữ nguyên.

## 8. Lưu ý Google Sheets API và credential

- **Thư viện:** `gspread` (`==6.2.1`). Mỗi lần chạy: `open_by_key(spreadsheet_id)` → `worksheet(worksheet_name)` → `get_all_values()`, khoảng 2 đến 3 lượt gọi API.
- **Cách đọc:** cả tab, không chỉ định range, không đặt `value_render_option` nên nhận **giá trị đã định dạng** (FORMATTED_VALUE) dạng chuỗi: số tiền và ngày đến theo định dạng hiển thị và locale của sheet. Dòng 1 là header; dòng trống bị bỏ; dòng ngắn được bù ô rỗng; mọi ô được strip.
- **Xác thực:** ADC qua `google.auth.default(scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"])`. Trên máy: đăng nhập ADC bằng OAuth client desktop đặt ở `auth/oauth2_desktop_client.json` (xem `docs/auth.md`). Trên Cloud Run: service account được share quyền Viewer trên sheet (chưa kiểm chứng).
- **Mã lỗi đang xử lý:** `RefreshError` (credential hết hạn) và `WorksheetNotFound` không retry; `APIError` HTTP `408`, `429`, `500`, `502`, `503`, `504` retry, `401`, `403` và mã khác không retry; `requests` timeout và lỗi kết nối retry; còn lại không retry.
- **Hạn mức:** code không đọc hạn mức và không nghỉ giữa các lượt gọi. Giới hạn đọc của Sheets API theo tài liệu Google là theo phút, theo project và theo user (chưa kiểm chứng giá trị áp dụng cho project này).
- **Secret Manager:** chỉ đọc `spreadsheet_id`, timeout 10 giây, không retry.
- **Bảo mật credential:**
  - Code không in token hay nội dung credential; credential do ADC quản lý, không đi qua code.
  - `auth/oauth2_desktop_client.json` bị `.gitignore` và `.dockerignore` chặn; lịch sử git chưa từng commit file này. Không đọc, không in, không commit file trong `auth/` trừ `__init__.py`.
  - `spreadsheet_id` **không được in ra log** (L09, người dùng yêu cầu ẩn 2026-12-19): câu log và câu lỗi chỉ ghi `worksheet_name`; lỗi timeout / kết nối của `requests` (URL chứa ID) chỉ ghi loại lỗi và `raise ... from None`. Code mới không được in `spreadsheet_id`.

## 9. Chưa theo chuẩn Phần 1

**Đây là nợ cần sửa. Code mới không được bắt chước.** Danh sách ghi từ lúc đọc repo và đánh giá data contract; bước rà soát đầy đủ sẽ bổ sung.

### Ảnh hưởng dữ liệu hoặc bảo mật

| File:dòng | Quy tắc bị lệch | Cách sửa đề xuất |
|---|---|---|
| `dbt/models/stg/stg_ads_spend.sql:105` | `sum(spend)` không xét `currency` (các nguồn đã có cột này); hiện toàn VND nên chưa sai | **Để sau (người dùng, 2026-12-19):** sau này có thể đặt `currency` cho ngân sách hoặc quy đổi tiền tệ; khi đó chọn giữa lọc VND, tách dòng ngoại tệ với trạng thái riêng, báo lỗi, hoặc quy đổi |
| `dbt/models/stg/stg_ads_spend.sql:15-31` | Mart nguồn không tồn tại lúc chạy (đang dựng lại dataset) thì platform đó biến mất mà job vẫn thành công (nghi ngờ) | Chờ người dùng xác nhận danh sách platform mong đợi, thiếu thì `error()` |

### Văn phong và vận hành

Không còn nợ đã biết (T04, L10 ngày 2026-12-19). Unit test, dbt test, git tag: người dùng không cần (K03).

## 10. Việc còn mở

- **Đã trả lời từ sheet thật (2026-12-18, xem mục 7):** locale `en_US`, tiền có dấu `,` hàng nghìn, ngày ISO, `month` dạng `YYYY-MM`; không có dòng tổng, ô gộp hay dòng trống xen giữa; `m122026` không trùng 11 khoá ngày 2026-12-18 (đến 2026-12-19 có 2 nhóm trùng do dòng nhập thêm, mục 7). Header đã đổi qua các tháng (`m012026` bộ tên cũ, `m022026`–`m032026` thiếu `optimization`). Tháng 1–3 cần đối soát và được sửa trên sheet, code giữ nguyên (mục 7).
- **Tab `Taxonomy`:** có dùng làm danh sách nhãn hợp lệ để kiểm tra trước khi load không?
- **Người nhập sheet:** ai nhập, quy trình đổi cấu trúc cột ra sao? Có chặn sửa header không?
- **File ngân sách khác:** ngoài file marketing này còn file của department / account khác không (mỗi file một Job)?
- **Đơn vị tiền ngân sách:** luôn là VND đúng không?
- **Ngưỡng lệch:** các ngưỡng 1%, 0,99, 0,95, ±0,3 và 3 ngày trong `int_recon_spend.sql` do ai chốt, còn đúng không? Sai lệch bao nhiêu thì coi là lệch?
- **Grain ngân sách (đã chốt 2026-12-19, L08):** một bộ 11 chiều được phép có nhiều dòng ngân sách và nhiều campaign; mart recon gộp thành một dòng mỗi khoá. Còn mở: đối soát theo cả công ty (hiện tại, mọi file ngân sách cộng chung) hay theo từng file ngân sách?
- **Bên đọc mart recon:** ai đọc (dashboard nào), có giả định `spend` là INT64 không? Đổi sang FLOAT64 có cần báo trước không?
- **`spreadsheet_id`:** đã ẩn khỏi log (L09).
- **Danh sách platform mong đợi:** Facebook, Google, TikTok, hay còn nguồn khác?
- **Múi giờ:** các tài khoản quảng cáo có cùng UTC+7 không? Tháng ngân sách tính theo giờ Việt Nam đúng không?
- **Lịch chạy:** recon chạy lúc nào so với các ETL quảng cáo, có bao nhiêu Job (file ngân sách), MODE của từng Job? Hạ tầng Scheduler, timeout Cloud Run không có trong repo.
- **Thay đổi dọn bảng tạm trong plugin (T01):** xếp vào nhật ký L hay giữ ở T?
- **Thư viện kéo theo (L01):** giữ như `etl-facebook-ads`, ghim thêm `oauthlib`, `python-slugify`, hay khoá hẳn bằng file khoá?
- **Repo khác (chỉ ghi lại, không sửa ở đây):**
  - `etl_tiktok_ads`: mart campaign chưa có `time_zone` như Facebook và Google.
  - `etl_google_ads`: git vẫn theo dõi 2 file `.DS_Store`.
  - Cả 3 repo quảng cáo (`transform_campaign_metadata.py`): tách tên campaign theo `|` mà không bỏ khoảng trắng của từng phần, phần thiếu gán `unknown`; nhãn có dấu cách hay thiếu phần sẽ không khớp ngân sách (chưa kiểm chứng trên tên campaign thật).

---

# PHẦN 3 — NHẬT KÝ CAN THIỆP CỦA CLAUDE

- **Mục đích:** ghi lại lỗi Claude đã sửa ở repo này, làm danh sách kiểm tra khi rà soát ETL chưa có AI can thiệp. Khi rà soát, đi theo cột **Cách phát hiện ở ETL khác**.
- **Mốc:** `v2.0.8` (tag image trong `cloudbuild.yaml`) là bản cuối chưa có AI can thiệp.
- **Quy tắc:** mỗi lần sửa code, Claude thêm một dòng vào cuối bảng phù hợp của **Nhật ký `etl-budget-reconcile`** và xoá nợ tương ứng ở mục 9 của Phần 2. Không sửa hay xoá dòng cũ; sửa lại thì thêm dòng mới và nhắc mã cũ.
- **Version:** ghi `Chưa phát hành` cho tới khi có version chính thức. Riêng cột này được cập nhật.
- **Tham chiếu từ `etl-facebook-ads`:** chép nguyên văn nhật ký của repo đó, chỉ dùng làm danh sách kiểm tra; mã L / T / K trong đó không phải của repo này.

## Nhật ký `etl-budget-reconcile`

### Sửa logic (L)

| Mã | Version | Lỗi và hậu quả | Cách phát hiện ở ETL khác | Cách đã sửa |
|---|---|---|---|---|
| L01 | Chưa phát hành | `requirements/base.in` không ghim phiên bản, `Dockerfile` chạy `pip-compile` mỗi lần build: image lấy bản mới nhất vào ngày build, có thể lên dbt 2.x hoặc bản lớn mới của pandas, gspread chưa kiểm thử. `requests` được import trực tiếp nhưng không khai báo | Mở `requirements/*.in` và `Dockerfile`: thư viện không có `==` và không có file khoá được commit; so các `import` thư viện ngoài với `requirements/*.in` | Ghim `==` 12 thư viện sẵn có, thêm `dbt-core==1.11.11` và `requests==2.34.2`, theo đúng bản trong venv đã kiểm thử (trùng `base.txt` trên máy và bản của `etl-facebook-ads`); không commit `base.txt`, không đổi `Dockerfile`. `pip-compile` giải được, 14/14 thư viện ghim ra đúng bản; 51/102 gói kéo theo vẫn lên bản mới hơn venv (có `oauthlib` 4.x, `python-slugify` 9.x), cách xử lý chờ người dùng chọn (mục 10) |
| L02 | Chưa phát hành | `Dockerfile` chạy `COPY . .` mà không có `.dockerignore`: build bằng `docker build` trên máy chép cả `venv/`, `.git/`, `__pycache__`, `dbt/target`, `dbt/logs`, `requirements/base.txt` và OAuth client `auth/oauth2_desktop_client.json` vào image. Build context khoảng 20.600 file | `Dockerfile` có `COPY . .` mà không có `.dockerignore`; liệt kê file bị gitignore nằm trong thư mục repo (`git status --ignored`) | Chép `.dockerignore` dùng chung của `etl-facebook-ads`, `etl_google_ads`, `etl_tiktok_ads` (giống hệt nhau). Đo bằng build tạm từ `busybox` có sẵn (builder cũ vì máy thiếu buildx), image tạm đã xoá: build context còn 35 file, 183,4 kB; 11/11 mục bị gitignore đã bị loại; code, `requirements/base.in`, `dbt/models` vẫn đủ. Không đổi `Dockerfile` |
| L03 | Chưa phát hành | Nhánh rỗng của `stg_ads_spend` ép `cast(null as int64) as spend`, trong khi cả 3 mart nguồn có `spend` FLOAT64 (L13 `etl-facebook-ads`, L11 `etl_google_ads`, L14 `etl_tiktok_ads`): khi không tìm thấy mart nào, kiểu `spend` của mart recon nhảy sang INT64 | Tìm nhánh rỗng của `stg` có kiểu khác cột thật của nguồn; so với `INFORMATION_SCHEMA.COLUMNS` của mart nguồn | Đổi thành `cast(null as float64)`. Render Jinja bằng hàm giả `config`, `var`, `run_query` (không chạy dbt): không có mart thì SQL khác đúng 1 dòng; 3 mart giả thì SQL giống hệt |
| L04 | Chưa phát hành | Nhánh `APIError` của `etl/extract_budget_allocation.py` đọc status bằng `e.response.status_code if e.response else None`; `requests.Response` mang mã lỗi có giá trị `False` nên status luôn là `None`: lỗi `408`, `429`, `5xx` không bao giờ được retry, job dừng ngay trước load và dbt, mart recon giữ số cũ; nhánh `401` / `403` cũng không chạy nên câu lỗi không nêu lỗi quyền truy cập | Tìm `if e.response else` hoặc `if response else` (kiểm tra truthiness của `requests.Response`); dựng `APIError` với response 429 giả, kiểm tra cờ `retryable` | Đổi thành `if e.response is not None`, không đổi dòng nào khác. Kiểm thử bằng client và response giả: trước khi sửa 10/10 mã đều `retryable=False`; sau khi sửa `408`, `429`, `500`, `502`, `503`, `504` là `True`, `401`, `403` là `False` kèm câu lỗi quyền truy cập, `400`, `404` là `False`. DAG giả với extract lỗi 429 hai lần: gọi extract 3 lần, chờ 60 rồi 90 giây, load và dbt chạy 1 lần; lỗi 403: dừng ngay sau 1 lần gọi, không load, không dbt |
| L05 | Chưa phát hành | Chuẩn hoá số tiền ở `etl/transform_budget_allocation.py` bỏ hết `,` và `.` rồi chỉ kiểm phần còn lại là số nguyên: số lẻ và dấu phân cách sai chỗ bị nuốt mà không báo lỗi (`1.5` và `1,5` thành 15, `1000000.50` thành 100000050, `12,34,567` thành 1234567), `actual_budget` và `status` sai mà job vẫn thành công. Phòng ngừa: sheet hiện dùng `en_US`, tiền số nguyên nên chưa xảy ra | Trong transform, tìm `.str.replace(".", ""` hoặc bỏ dấu phân cách trước khi kiểm định dạng; chạy transform với `1.5`, `1000000.50`, `12,34,567` | Kiểm định dạng trước khi bỏ dấu: chỉ nhận `-?\d+`, `-?\d{1,3}(,\d{3})+` hoặc `-?\d{1,3}(\.\d{3})+`, còn lại `raise ValueError` như khối kiểm tra sẵn có; giữ khối chặn ô có cả `,` lẫn `.`. Kiểm thử bằng dữ liệu giả: 13 giá trị, 9 giữ nguyên kết quả, 4 giá trị sai chuyển sang báo lỗi; 4 sheet giả 200 dòng (dấu `,`, số trơn kiểu `m012026`, dấu `.`, có cột thừa) cho DataFrame và kiểu cột giống hệt trước khi sửa. Cập nhật `docs/etl.md`. `1,500` / `1.500` vẫn hiểu là 1.500 |
| L06 | Chưa phát hành | Chuẩn hoá `start_date` / `end_date` ở `etl/transform_budget_allocation.py` dùng `pd.to_datetime(errors="coerce")` không chỉ định định dạng; pandas 3 đoán định dạng từ ô đầu tiên rồi áp cho cả cột: `05/03/2026` thành 3 tháng 5, ngày khác định dạng với ô đầu hoặc ô trống, `2026-02-30`, chữ `1/3 - 31/3` thành NULL mà không báo lỗi (`total_effective_time`, `total_passed_time` bằng 0, trạng thái theo ngày sai); cả cột không đọc được thì gãy `TypeError` khó hiểu; `end_date` trước `start_date` cho `total_effective_time` âm. Phòng ngừa: sheet hiện ghi ngày ISO | Trong transform, tìm `pd.to_datetime(` không có `format=` hoặc có `errors="coerce"` mà không kiểm NaT sau đó; chạy transform với một tab trộn ngày ISO và `dd/mm/yyyy` | Đọc theo `format="%Y-%m-%d"`; ô trống, sai định dạng hoặc ngày không có thật thì `raise ValueError` kèm số dòng lỗi và giá trị mẫu; `end_date` trước `start_date` thì `raise ValueError`; công thức hai cột thời gian giữ nguyên. Người dùng chọn ô ngày trống thì báo lỗi. Kiểm thử bằng dữ liệu giả: 13 ca, 4 ca hợp lệ (gồm đợt một ngày, ô có khoảng trắng) giữ nguyên kết quả, 9 ca sai (đọc nhầm, NULL không báo, `TypeError`, ngày ngược) chuyển sang `ValueError`; 4 sheet giả 200 dòng ngày ISO hợp lệ cho DataFrame và kiểu cột giống hệt trước khi sửa. Cập nhật `docs/etl.md`. Chưa kiểm ngày nằm trong tháng của tab (đi cùng nợ `month`) |
| L07 | Chưa phát hành | `etl/transform_budget_allocation.py` không kiểm cột `month`: `2026-3`, `2026-03-01`, `Mar 2026` đi thẳng vào raw và không khớp `month` của mart chi tiêu; `03/2026`, `2026-13`, ô trống cho `year` = 0; dòng `2026-02` nằm trong tab tháng 3, hay ngày ngoài tháng, vẫn được nhận. UPSERT xoá theo các giá trị `month` của lần nạp mới, nên khi `month` bị sửa giữa hai lần nạp, dòng cũ nằm lại vĩnh viễn trong bảng tháng và thành ngân sách thừa trên mart | Tìm `month` / `year` suy bằng `pd.to_datetime(..., errors="coerce")` hoặc `fillna(0)` mà không kiểm định dạng; kiểm tra transform có so `month` với tháng mà job đang chạy không; với UPSERT theo khoá lấy từ dữ liệu, nạp hai lần với khoá khác nhau rồi đếm dòng | `transform_budget_allocation` nhận thêm `worksheet_name`, DAG truyền vào (đổi chữ ký hàm). `worksheet_name` phải dạng `mMMYYYY`; `month` phải khớp `^\d{4}-(0[1-9]\|1[0-2])$` và bằng tháng của tab; `start_date` / `end_date` phải nằm trong tháng; sai thì `raise ValueError` kèm số dòng và giá trị mẫu; `year` lấy 4 ký tự đầu của `month`. Đọc sheet thật (chỉ đọc): tab 04–12 không vi phạm các kiểm tra mới. Kiểm thử bằng dữ liệu giả: 12 ca, 3 ca hợp lệ giữ nguyên kết quả, 9 ca sai chuyển sang `ValueError`; năm nhuận `m022028` nhận 29/02; 4 sheet giả 200 dòng (tháng 31, 30, 28 ngày, có cột thừa) cho DataFrame và kiểu cột giống hệt trước khi sửa; DAG giả truyền đúng `worksheet_name`, tab tháng 12 chứa `month` tháng 11 thì dừng trước load và dbt. Cập nhật `docs/etl.md` |
| L08 | Chưa phát hành | `int_recon_spend` join từng dòng ngân sách với chi tiêu đã gộp theo 11 khoá: khoá có nhiều dòng ngân sách (nhiều campaign trùng tên và nhiều dòng ngân sách thật, hoặc nhiều đợt) thì mỗi dòng nhận **trọn** chi tiêu. Đã xảy ra ở `m122026`: CTKM Aptamil Facebook Reach có 2 campaign thật (4.999.772 + 4.999.566) và 2 dòng ngân sách 5 triệu; mart hiện chi tiêu 19.998.676 và `🔴 Over Budget` thay vì 9.999.338 trên 10 triệu, `🔵 Completed` | Trong model join ngân sách với chi tiêu, so grain hai phía: một phía đã `group by` khoá còn phía kia không. Trên BigQuery: nhóm mart theo khoá join, tìm nhóm có nhiều hơn một dòng và cùng `spend` | Người dùng chọn kết quả mỗi khoá một dòng (đổi grain mart recon, **thay đổi major**). Thêm CTE gộp `budget_allocation` theo 11 khoá trước join: cộng 4 cột tiền và 7 cột `grouped_*`, `string_agg(distinct details, ' \| ')`, `min(start_date)`, `max(end_date)`, `total_effective_time` tính lại, `max(total_passed_time)`; join và CASE `status` giữ nguyên; tên và thứ tự cột không đổi. Kiểm thử bằng DuckDB (venv tạm, SQL chuyển từ BigQuery bằng sqlglot, hôm nay cố định 2026-12-19) trên dữ liệu giả: Aptamil ra 1 dòng 10 triệu / 9.999.338 `🔵 Completed`; Nan 28 + 20 triệu ra 1 dòng 48 triệu; hai đợt khác ngày ra 1 dòng 01–31; 10 dòng thành 7, mỗi khoá đúng 1 dòng; tổng `spend` từ 84.497.719 về đúng nguồn 47.498.381; tổng `actual_budget` không đổi; khoá một dòng và dòng chỉ có chi tiêu giống hệt trước theo giá trị. Cập nhật `docs/dbt.md` |
| L09 | Chưa phát hành | `spreadsheet_id` (ID file ngân sách) bị in ra log ở 18 câu log và câu lỗi của `main.py`, backfill, DAG và extract; lỗi timeout / kết nối của `requests` còn mang URL `.../v4/spreadsheets/<ID>` qua `{e}` và qua traceback (`raise ... from e`, entrypoint in `traceback.print_exc()`) | Tìm biến ID tài nguyên trong f-string của `print` / `raise`; giả lập `ConnectionError` có URL chứa ID giả rồi tìm ID trong toàn bộ output, gồm traceback | Người dùng yêu cầu ẩn. Bỏ `{spreadsheet_id}` khỏi mọi câu (giữ `worksheet_name`); 2 nhánh `requests` timeout / kết nối chỉ ghi `type(e).__name__` và `raise error from None`, cờ `retryable = True` giữ nguyên. Kiểm thử bằng client giả với ID giả: 6 loại lỗi (kết nối, timeout, API 429, API 403, `WorksheetNotFound`, lỗi khác) chạy qua DAG kèm `traceback.print_exc()`: trước khi sửa nhánh kết nối và timeout lộ ID, sau khi sửa không loại nào lộ; số lượt retry không đổi (3 / 3 / 3 / 1 / 1 / 1); luồng thành công không lộ ID và `open_by_key` vẫn nhận đúng ID |
| L10 | Chưa phát hành | Nhánh rỗng của `stg_budget_allocation` (khi chưa có bảng raw nào) ép 11 cột tiền thành `NUMERIC`, trong khi raw là INT64: kiểu các cột tiền của mart recon đổi theo việc có hay chưa có bảng raw. Cùng loại với L03 | Tìm nhánh rỗng (`from unnest([])`) của `stg` có kiểu khác cột thật của nguồn | Đổi 11 cột thành `cast(null as int64)`; nhánh có bảng raw không đổi |

### Sửa trình bày (T)

| Mã | Version | Nội dung | Cách phát hiện ở ETL khác |
|---|---|---|---|
| T01 | Chưa phát hành | Đồng bộ `plugins/google_bigquery.py` với bản dùng chung của 3 repo quảng cáo (cùng mã băm): đổi tên class `internalGoogleBigqueryLoader` thành `InternalGoogleBigqueryLoader` và sửa import ở `etl/load_budget_allocation.py` (bản đổi tên chưa commit trước đó làm pipeline lỗi `ImportError` khi khởi động); `parents[2]` thành `parents[1]`; `except:` thành `except ValueError:`; `{str(e)}` thành `{e}` kèm `from e`; chính tả log. Kèm một thay đổi nhỏ ở nhánh UPSERT nhiều khoá mà repo này không dùng: `try/finally` bao cả bước tạo bảng tạm, `DROP TABLE IF EXISTS` (xếp L hay T: mục 10). Kiểm thử: chuỗi DAG import được, `load()` vẫn nhận `mode="upsert"`, `keys=["month"]`, schema suy ra từ sheet giả giống hệt trước khi sửa 30/30 cột | Tìm `class internal`, `except:`, `parents[`, `{str(e)}`; so mã băm `plugins/google_bigquery.py` với các repo khác |
| T02 | Chưa phát hành | Bỏ `.DS_Store`, `auth/.DS_Store` khỏi git bằng `git rm --cached`, file trên máy giữ nguyên; `.gitignore` đã chặn sẵn. Trước đó file nhị phân này khác nhau giữa `main` và `branch_2x`, dễ gây xung đột merge | `git ls-files \| grep -i ds_store` |
| T03 | Chưa phát hành | Đồng bộ `docs/` với code: `etl.md` (ADC thay vì service account, `get_all_values`, cách chuẩn hoá số và ngày đúng code, tên class mới, bỏ chữ "campaign insights"); `dbt.md` (`tag:mart,tag:recon`, `dbt_budget_reconcile`, tag thật của model, bản dbt đã ghim, ký tự xuống dòng trên macOS, chính tả); `auth.md` (bỏ dòng lặp, thêm Secret Manager API và Sheets API, bỏ tên cũ `pipeline_recon_ads`, sheet chỉ cần quyền Viewer, `bashß`); `dags.md` (thêm `MODE`, cách đặt `worksheet_name`, luồng retry, chính tả); `requirements.md` bỏ tiêu đề Facebook Ads | So từng câu trong `docs/` với code; tìm tên repo khác, tên hàm sai và tham số không còn tồn tại |
| T04 | Chưa phát hành | Văn phong và vận hành theo Phần 1: `parents[...]` đúng cấp ở 7 file (trước đó `main.py`, `dags`, `etl/*` trỏ ra thư mục cha của repo, `backfill`, `dbt/run.py` trỏ vào chính thư mục con; chạy `python dags/dags_budget_reconcile.py` hay `python etl/load_budget_allocation.py` từ thư mục khác báo `ModuleNotFoundError`); thêm `from e` cho 5 chỗ `raise` trong `except` ở `main.py`, backfill và sửa câu `due to.`; đưa `default()` vào `try` của khối init extract (lỗi ADC ra `RuntimeError` có câu lỗi chuẩn, vẫn không retry); transform bỏ import `traceback`, sửa `mising`, thêm `df = df.copy()`; thêm `-> None`, type hint, dấu phẩy cuối; `Return:` thành `Returns:`; `form CLI` thành `from CLI`; comment loại lỗi API thụt 8; list `cmd` của dbt mỗi phần tử một dòng; bỏ `f` ở dòng đầu không có biến; bỏ khoảng trắng cuối dòng. Kiểm thử: so code chuẩn hoá bằng `ast.unparse` trước / sau, khác biệt đúng bằng danh sách trên; `ROOT_FOLDER_LOCATION` của 7 file đều là gốc repo; chạy lại bộ kiểm thử L04, L07, L09 đều đạt; transform không còn sửa DataFrame của bên gọi, kết quả giống hệt; backfill `--input_month 2026-13` giữ lỗi gốc trong traceback | Tìm `parents[`, `raise` trong `except` thiếu `from e`, `due to."`, `):` không có `->`, dòng có khoảng trắng cuối |

### Đã xem xét, không sửa (K)

| Mã | Nội dung | Lý do giữ nguyên |
|---|---|---|
| K01 | `dbt/profiles.yml` ghi cứng project, trong khi ETL ghi raw vào biến `PROJECT` | Chủ ý, không sửa: cả `etl-facebook-ads`, `etl_google_ads`, `etl_tiktok_ads` ghi cứng cùng project; người dùng chốt giữ. `PROJECT` phải trùng project trong `profiles.yml` (mục 6 của Phần 2) |
| K02 | Join 11 chiều bằng `=` phân biệt hoa thường, khoảng trắng, `unknown` giữa nhãn trên sheet và nhãn tách từ tên campaign | Người dùng (2026-12-19): không phải lỗi code, kiểm soát ở input dữ liệu (dropdown trên sheet, quy ước đặt tên campaign). Ghi chú cho 3 repo quảng cáo ở mục 10 vẫn giữ |
| K03 | Chưa có unit test, dbt test, git tag version | Người dùng (2026-12-19): không cần. Kiểm thử mỗi lần sửa vẫn làm bằng dữ liệu giả và ghi ở cột Cách đã sửa |

## Tham chiếu từ `etl-facebook-ads`

- **Mục đích:** ghi lại lỗi Claude đã sửa, làm danh sách kiểm tra khi rà soát ETL chưa có AI can thiệp. Khi rà soát, đi theo cột **Cách phát hiện ở ETL khác**.
- **Mốc:** `v2.0.4` là bản cuối chưa có AI can thiệp.
- **Quy tắc:** mỗi lần sửa code, Claude thêm một dòng vào cuối bảng phù hợp và xoá nợ tương ứng ở mục 9. Không sửa hay xoá dòng cũ; sửa lại thì thêm dòng mới và nhắc mã cũ.
- **Version:** ghi `Chưa phát hành` cho tới khi có version chính thức. Riêng cột này được cập nhật.

### Sửa logic

| Mã | Version | Lỗi và hậu quả | Cách phát hiện ở ETL khác | Cách đã sửa |
|---|---|---|---|---|
| L01 | Chưa phát hành | Mart dùng chung cho mọi tài khoản, dựng lại toàn bộ mỗi lần chạy, nhưng chỉ join metadata của tài khoản đang chạy. Tài khoản khác mất tên, trạng thái, phân loại (NULL / ❓); `spend` vẫn đúng | Trong `dbt/models`, tìm `var('account')` hoặc `var('department')` ở bảng được join, trong khi `stg` gộp bằng `LIKE` và mart có tên `all_all`. Trên BigQuery: mart có nhiều `account` nhưng chỉ một tài khoản có tên | Thêm `stg_campaign_metadata`, `stg_adset_metadata`, `stg_ad_metadata`, `stg_ad_creative` gộp mọi tài khoản; `int_*` join theo `department`, `account`, `account_id` và ID đối tượng |
| L02 | Chưa phát hành | Chiến dịch REACH chủ ý lấy impressions làm `result`, nhưng cấp ad gắn `result_type` là `reach` còn cấp campaign gắn `impressions`. Người đọc mart cấp ad hiểu nhầm là số người tiếp cận | Trong các file `transform_*_insights.py`, so nhánh `mapped_action in {"reach", "impressions"}`: giá trị lấy từ `impressions` thì `rtype` cũng phải là `impressions` | `transform_ad_insights.py` gắn cố định `impressions`. Dữ liệu cũ giữ nhãn `reach` cho tới khi backfill |
| L03 | Chưa phát hành | Mục tiêu THRUPLAY lấy `video_view` (xem từ 3 giây) làm `result`, thường cao hơn ThruPlay thật (xem hết hoặc ít nhất 15 giây), làm chi phí trên mỗi kết quả thấp giả | Tìm `"THRUPLAY": "video_view"` trong `transform_*_insights.py`, và kiểm tra `fields` của extract insights có `video_thruplay_watched_actions` không | Extract lấy thêm `video_thruplay_watched_actions`; transform lấy `result` từ field này, gắn `result_type` là `thruplay`, thiếu field thì `result` bằng 0; bỏ cột thô trước khi load. Dữ liệu cũ giữ `video_view` cho tới khi backfill |
| L04 | Chưa phát hành | Hai DAG con chạy song song cùng UPSERT `campaign_metadata`, có thể để lại hai dòng cho một campaign. dbt join làm **nhân đôi `spend`** ở cả hai mart | Tìm bảng metadata được nhiều DAG con chạy song song (`ThreadPoolExecutor`) cùng ghi. Trên BigQuery: nhóm bảng metadata theo khoá UPSERT, tìm nhóm có nhiều hơn một dòng | Giữ nguyên DAG; `stg_campaign_metadata` dùng `qualify row_number()` chỉ giữ một dòng cho mỗi `department`, `account`, `account_id`, `campaign_id`. Raw không đổi |
| L05 | Chưa phát hành | API bỏ hẳn field `actions` khi quảng cáo chưa có tương tác. Cả ngày không dòng nào có thì DataFrame thiếu cột, transform lỗi `Length of values`, DAG con dừng trước metadata và dbt. Dễ gặp ở `today` lúc sáng sớm hoặc tài khoản nhỏ | Tìm `df.get("...", [])` được lặp rồi gán lại thành cột; chạy thử transform với DataFrame thiếu cột API có thể không trả về | `transform_ad_insights.py`, `transform_campaign_insights.py` tạo cột `actions` bằng `None` khi thiếu, vòng lặp sẵn có đổi thành list rỗng |
| L06 | Chưa phát hành | **Lộ `access_token` ra log:** SDK đặt token trong URL, lỗi kết nối in `{e}` kèm URL; `raise ... from e` khiến traceback in lại lỗi gốc, kể cả lỗi 190 có token trong message. Lỗi mạng còn bị coi là không retry | Trong các file extract, tìm `{e}` và `from e`; kiểm tra token có nằm trong URL hoặc params không. Trong log cũ, tìm `access_token=` và `Malformed access token` | 6 file extract: không in `{e}`, dùng `raise error from None`, chỉ in loại lỗi hoặc status, mã và message đã che token; thêm nhánh `RequestException` với `retryable = True` |
| L07 | Chưa phát hành | Metadata không bao giờ retry: DAG đọc `failed_*_ids` / `retryable` từ DataFrame, nhưng extract `raise` ngay. Một ID lỗi làm mất các ID đã lấy và DAG con dừng trước dbt, mart giữ số cũ | Trong DAG, tìm `getattr(df` đọc `failed_*_ids` hoặc `retryable`, rồi kiểm tra extract có thật sự trả về không; tìm vòng lặp gọi API từng ID mà `raise` ngay ở ID lỗi đầu tiên | 4 file extract metadata / creative giữ ID đã lấy, trả ID lỗi tạm thời qua `df.attrs`, bỏ qua ID lỗi vĩnh viễn; DAG đọc `df.attrs` và dừng khi không lấy được ID nào. Response hỏng, vd. trang lỗi HTML (SDK báo `TypeError` hoặc `FacebookBadObjectError`), cũng được retry |
| L08 | Chưa phát hành | Bảng quy đổi thiếu `CONVERSATIONS`, mục tiêu tin nhắn hiện hành. `result` của chiến dịch tin nhắn thành 0 (`unknown`) hoặc lấy nhầm số lead; `messaging_conversations_started` vẫn đúng | So `_MAPPING_GOAL_ACTION` với `AdSet.OptimizationGoal` của SDK đang dùng. Trên BigQuery: tìm dòng có `messaging_conversations_started > 0` mà `result_type` là `unknown` hoặc lead | Thêm `CONVERSATIONS` quy về `onsite_conversion.messaging_conversation_started_7d` ở hai file `transform_*_insights.py`. Dữ liệu cũ sai cho tới khi backfill |
| L09 | Chưa phát hành | Facebook trả trang lỗi HTML lúc trục trặc tạm thời: SDK coi là gọi thành công rồi lỗi khi đọc nội dung, code xếp vào lỗi không retry. DAG con dừng trước metadata và dbt, mart giữ số cũ. Bổ sung cho L07 | Trong các file extract, kiểm tra nhánh retry có bắt lỗi response không phải JSON không; giả lập response HTML với HTTP 200 và 503 | `extract_ad_insights.py`, `extract_campaign_insights.py` thêm `FacebookBadObjectError`, `TypeError` vào nhánh lỗi kết nối, `retryable = True` |
| L10 | Chưa phát hành | `base.in` không ghim phiên bản, `Dockerfile` chạy `pip-compile` mỗi lần build: image lấy bản mới nhất vào ngày build, có thể tự đổi phiên bản API Facebook (SDK) hoặc lên dbt 2.x (`pip-compile` đã thử kéo dbt 2.0.15) | Mở `requirements/*.in` và `Dockerfile`: thư viện không có `==` và không có file khoá được commit | Ghim `==` 13 thư viện trực tiếp và thêm `dbt-core==1.11.11`, theo đúng bản trong `base.txt` đã kiểm thử; không commit `base.txt`. Thư viện kéo theo vẫn có thể đổi bản trong khoảng cho phép |
| L11 | Chưa phát hành | `transform_campaign_insights.py` ghi `None` khi không khớp mục tiêu nên cả cột `result` thành số thực, còn cấp ad là số nguyên. Plugin suy schema từ ngày đầu tạo bảng tháng, nên `result` raw campaign lúc `INT64` lúc `FLOAT64`, và kiểu `result` ở mart campaign đổi theo thời gian. Giá trị không sai | So kiểu cột metric giữa các bảng raw cùng loại (`INFORMATION_SCHEMA.COLUMNS`); trong transform tìm `append(value)` mà không thay `None` bằng 0 | Transform campaign ghi `0` / `unknown` ngay như cấp ad; `stg_campaign_insights`, `stg_ad_insights` ép `cast(result as int64)` để mart luôn là `INT64`. Kiểu `result` ở mart campaign có thể đổi từ `FLOAT64` sang `INT64` |
| L12 | Chưa phát hành | `Dockerfile` chạy `COPY . .` mà không có `.dockerignore`: build bằng `docker build` trên máy chép cả `venv/`, `.git/`, `__pycache__`, `dbt/target`, `requirements/base.txt` và mọi file bí mật bị gitignore (nếu có) vào image. Build context 27.061 mục, image to và có thể chứa bí mật | `Dockerfile` có `COPY . .` mà không có `.dockerignore`; liệt kê file bị gitignore nằm trong thư mục repo trên máy (`git status --ignored`) | Thêm `.dockerignore` dùng chung với `etl_google_ads`. Build context còn 80 mục, vẫn đủ code, `requirements/base.in`, `dbt/` gồm models. Không đổi `Dockerfile` |

### Sửa trình bày và chính tả (không đổi logic)

| Mã | Version | Nội dung | Cách phát hiện ở ETL khác |
|---|---|---|---|
| T01 | Chưa phát hành | Cách dòng, khoảng trắng thừa, dấu phẩy cuối, thụt lề, nhóm import, docstring 5 ý ngắn gọn | Đối chiếu mục Văn phong code Python ở Phần 1 |
| T02 | Chưa phát hành | Chính tả, câu log, emoji sai trong code và `docs/` | Tìm `extractio `, `Successfull `, `form CLI`, `Writer data`, `🔁`, `due to."` |
| T03 | Chưa phát hành | Đổi `internalGoogleBigqueryLoader` thành `InternalGoogleBigqueryLoader`; `{str(e)}` thành `{e}` | Tìm `class internal`, `{str(e)}` |
| T04 | Chưa phát hành | Thêm `from e` cho 15 chỗ `raise` trong `except` ở `main.py` và 3 file backfill, để traceback ghi rõ lỗi gốc | Trong `main.py` và `backfill/`, tìm `raise` nằm trong `except` mà không kết thúc bằng `from e`. Riêng extract có token trong URL thì dùng `from None` (xem L06) |
| T05 | Chưa phát hành | Sửa cấp `parents[...]` ở 22 file để `ROOT_FOLDER_LOCATION` trỏ đúng thư mục gốc repo. Trước đó chạy riêng một file báo `ModuleNotFoundError`; chạy từ `main.py` không bị ảnh hưởng | Tìm `parents[`: file ở gốc phải là `[0]`, file trong thư mục con một cấp phải là `[1]` |
| T06 | Chưa phát hành | Thêm `df = df.copy()` ở `transform_ad_insights.py`, `transform_campaign_insights.py` để không sửa thẳng lên DataFrame của bên gọi | Trong các file `transform_*`, tìm file không có `df.copy()` |
| T07 | Chưa phát hành | Thêm `-> None` cho 8 hàm `main`, `backfill` (3 file), 3 hàm DAG, `dbt_facebook_ads`; viết lại principle docstring 2 từ ở 4 file transform thành 3 đến 5 từ; bỏ khoảng trắng căn thẳng hàng trước `=` ở `_dags_ad_insights.py` | Tìm `def` có `):` mà không có `->`; đếm số từ mỗi principle; tìm `[a-z_]  += ` |
| T08 | Chưa phát hành | Tách `fields` viết thẳng trong lời gọi `api_get` thành biến list ở 4 file extract metadata / creative (8 chỗ); field nằm trong vòng lặp ID được khai báo trước vòng lặp. Field gửi lên API không đổi | Tìm `fields=[` trong file extract |
| T09 | Chưa phát hành | Khối `except` insights ở 2 file `_dags_*_insights.py`: dòng ⚠️ in trước khi xét retry nên lỗi dừng job vẫn hiện ⚠️ và câu lỗi gốc bị in hai lần. Chuyển ⚠️ xuống sau 2 lệnh raise; đổi `extraction` thành `processing` vì khối bao cả transform và load; đồng bộ `non-retryable error`. Lỗi DAG vẫn ghi tài khoản và ngày, lỗi gốc vẫn hiện trong traceback | Trong DAG, tìm `print` nằm trước `raise` trong cùng `except`; kiểm tra câu lỗi có nêu đúng bước không |
| T10 | Chưa phát hành | Đổi `except:` trống thành `except ValueError:` trong `_infer_df_schema` của `plugins/google_bigquery.py` (thử đổi chuỗi có dấu chấm sang FLOAT64). Trước đó bắt cả `KeyboardInterrupt` và lỗi do bug; kiểu cột suy ra không đổi | Tìm `except:` |
| T11 | Chưa phát hành | Thêm `requests` vào `requirements/base.in`: 6 file extract import `requests.exceptions` trực tiếp (từ L06) nhưng chỉ có nhờ thư viện khác cài kèm. Không ghim phiên bản | So các `import` thư viện ngoài trong code với `requirements/*.in` |
| T12 | Chưa phát hành | Đồng bộ `docs/` với code: `dbt.md` sửa `select` thành `tag:campaign`; `auth.md` bỏ dòng lặp và tên repo cũ `pipeline_recon_ads`; `etl.md` sửa `level`, thêm `AdCreative`, sửa mô tả ép kiểu, bổ sung retry, bảo mật token, cách tính `result`, cluster và khoá `ad_creative`; `dags.md` thêm luồng chạy | So từng câu trong `docs/` với code; tìm tên repo khác và tham số không còn tồn tại |
| T13 | Chưa phát hành | Thêm nhóm `# MacOS metadata` chặn `.DS_Store` vào `.gitignore`. Chưa có `.DS_Store` nào bị git theo dõi | `git ls-files \| grep -i ds_store`; kiểm tra `.gitignore` có chặn `.DS_Store` không |

### Đã xem xét, không sửa

| Mã | Nội dung | Lý do giữ nguyên |
|---|---|---|
| K01 | `required_cols` trong `transform_ad_insights.py`, `transform_campaign_insights.py` chỉ có `date_start`, `date_stop` | Xem mục 8 của Phần 2. Bắt buộc thêm cột có thể làm job dừng oan, vd. ngày 0 impression, 0 spend nhưng vẫn có action do phân bổ chuyển đổi |

Lỗi đã phát hiện nhưng **chưa sửa** nằm ở mục 9 của Phần 2; khi rà soát ETL khác, kiểm tra cả các lỗi đó.
