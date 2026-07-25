# `ref_audio` + `speaker_id` source switch — response to canto-tts's normalization proposal

> **狀態**:調查 + 決策 + 實現全部完成 · 2026-07-25。
> **對應收到嘅提案**:canto-tts 側文件「Handoff spec 給 canto-hk-speech-pipeline(長遠正規化)」,
> 建議 (a) 保證 `.embed.npy` sidecar contract / (b) manifest 加 `speaker_conf` / (c) manifest
> 直接出 `ref_audio`,擇一即可。

---

## 1. 一句總結

冇擇一 —— **實際做嘅係根因修復**:`manifest.build` 一路用緊 legacy、覆蓋率好低嘅
`segments.speaker_id`(_unk fallback 40.9%),而唔係已經全 corpus 覆蓋嘅 `speakers` cluster
table(T9 之後 100% cover)。換咗 source column 之後 `_unk` 跌到 **0.003%**,順手加埋
`ref_audio`(選項 (c) 嘅內容)先變成幾乎零成本。選項 (a)(sidecar contract)**冇採用** —— 查落
去反而係三個入面風險最高嗰個。

---

## 2. 調查發現

### 2.1 canto-tts 嘅前提已經過時

`pipeline/nodes/manifest.py` 個 module docstring(投入之前)寫住:「`speakers` 表淨係 cover
`rthk` source,故意唔 join 佢」—— 呢個係 P3 S3 階段(舊)嘅狀態記錄。而家(T9,2026-07-25,
`speaker.cluster` 全 corpus 行過)`speakers` 已經 **100% cover 晒 3 個 source**:

| Source | segments | speakers 表有 row |
|---|---|---|
| youtube | 596,935 | 596,935 |
| rthk | 106,341 | 106,341 |
| podcast | 538,334 | 538,310(24 個 embedding read_failed) |

但 `manifest.build` 一路用緊 **legacy** `segments.speaker_id`(得 455,299 個 P0-import 舊
row 有值,其餘 786,311 個 NULL → fallback `{source}_unk`)。實測現有 manifest(換之前):
**`_unk` 比例 40.9%**(746,474 行入面 305,521 行) —— 比 canto-tts 講嘅 24.5% 仲差(佢哋個
subset 可能經過額外篩選)。

### 2.2 `.embed.npy` sidecar 已經有已知脆弱史

- 2026-07-04(§7.3,`docs/REARCHITECTURE_IMPLEMENTATION_PLAN.md`):owner 批准刪除成個 569GB
  嘅 `filtered/` 樹 —— 呢個正正就係舊 `.embed.npy` sidecar 所在位置。
- `pipeline/nodes/speaker.py` 有專門嘅 `discover_stale_embed()` / `verify_existing` 修復
  機制,處理「`embedding_ref` 指住嘅檔案唔喺度」呢個情況 —— 即係話 sidecar 過期/消失係一個
  已知、要主動修復嘅問題,唔係假設性風險。
- `speaker_embeddings` 表現存 24 個 `read_failed` provenance row(embedding 讀取失敗)。

**關鍵發現**:embedding 向量本身**已經直接存喺 DuckDB**(`speaker_embeddings.embedding
FLOAT[192]`,1,241,586 個 row 全部有值),唔淨係得 sidecar path。即係話「保證 sidecar
contract 永遠存在」(選項 (a))本身就係保護緊一個比 DB-native column 更脆弱嘅嘢 —— 冇必要。

### 2.3 Ref_audio 配對邏輯已經有現成 code

`pipeline/nodes/calibrate.py::speaker_ref_segment()`(2026-07-23,T9 UI gap 修復)已經做緊
一模一樣嘅嘢 —— 揀同 `speaker_id` 另一條 ≥3s clip,俾 calibrate UI 嘅 speaker cross-check
用。將呢個邏輯 batch 化落 manifest export,技術上冇難度。

Cluster size 分佈(14,330 個 distinct speaker):

| Cluster size | 數量 |
|---|---|
| singleton(1) | 114(0.8%) |
| 2–9 | 789 |
| 10–99 | 3,107 |
| 100+ | 1,676 |

得 114 個 singleton cluster(0.8%)冇得配對 —— 即係 99%+ 嘅 speaker 都有另一條 clip 可以
提供做 ref_audio。

### 2.4 `gender` 唔受影響

`speakers.gender` 全部都係 `'unknown'`(clustering 本身唔填呢個欄位);`segments.gender`(legacy)
一半係 `'unknown'`,一半係 `NULL`。兩邊都冇真實 gender 訊號,揀邊個 source column 都唔會令
gender 變好或變差 —— 呢個欄位保持用 `segments.gender` 唔郁。

---

## 3. 決策(owner 確認,2026-07-25)

| 提案項目 | 決定 | 原因 |
|---|---|---|
| Scope | 文件 + 順手實現(唔淨係寫文件) | 根因已查到,分開兩輪嚟返多一輪 |
| `speaker_id` source | **直接 replace**(legacy → modern cluster table) | `_unk` 40.9% 本身就係 data quality 問題,值得直接修,唔留舊值 |
| `ref_audio` 內容 | 另一條 segment 嘅 **audio_path**(唔係 embedding 向量) | canto-tts 動機係擺脫 sidecar 依賴;audio_path 俾佢哋自己再 embed 或者直接做 reference conditioning,manifest.jsonl 檔案體積亦唔會因為塞 192-dim 向量而暴脹 |
| (a) sidecar contract | **不採用** | 查到本身已經有更穩陣嘅 DB-native 替代(§2.2) |
| (b) speaker_conf | 未加(冇明確要求,`_unk` 而家已經跌到 0.003%,`speaker_id` 本身個 `_unk` 後綴已經係一個天然嘅 confidence signal) | 避免加冇人要求嘅欄位 |

---

## 4. 已實現嘅改動

### 4.1 `pipeline/nodes/manifest.py`

- `MANIFEST_DISCOVER_SQL` 加 `LEFT JOIN speakers sp ON s.id = sp.id`,`speaker_id` 欄位由
  `s.speaker_id` 換做 `sp.speaker_id`(fallback 邏輯不變:`speaker_id or f"{source}_unk"`)。
- 新函數 `_assign_ref_audio(entries)`:喺 `build_manifest()` build 完成之後,對已經 build
  好嘅 entries list 做一次 in-memory grouping —— 每個真實(非 `_unk`)speaker_id 底下嘅
  manifest-eligible members,按 `id` 排序,組成一個 deterministic ring(每個指向下一個,
  最後一個轉返去第一個)。冇加額外 SQL join,因為 manifest 入面每條 segment 本身已經係
  3–20s(Hard Constraint 5),唔使再篩 duration。
- Singleton cluster / `_unk` bucket:`ref_audio` 完全唔設(never null,跟 `text_pause`/
  `punct_audit` 一致嘅「唔可靠就唔設,唔畀 null」慣例)。

### 4.2 實測結果(全 corpus,`manifest.build`,746,474 entries)

| Metric | 換之前 | 換之後 |
|---|---|---|
| `_unk` speaker_id 比例 | 40.9%(305,521 行) | **0.003%**(24 行,全部係 embedding read_failed) |
| `n_speakers` | 8,718 | **11,419** |
| `ref_audio` 覆蓋率 | — | **99.71%**(744,309/746,474) |
| Entry count / hours / tier 分佈 | 746,474 / 1689.0h | 完全不變 |

### 4.3 Breaking change 提醒(canto-tts 側要知)

`speaker_id` 嘅**具體數值**呢次全部一次過變咗(唔止係補返 `_unk` 嗰啲,連本身有 legacy
speaker_id 嘅 segment 個值都變咗,因為換咗成個 source column)。**唔好喺 code/checkpoint
入面 hard-code 任何具體 `speaker_id` 字串**,分組邏輯應該淨係喺單一份 export 之內用。之後
每次 `speaker.cluster` 全 corpus 重跑,`speaker_id` 嘅字串都可能再變(cluster ID 唔係一個
持久嘅「人」identity,只係嗰次 clustering run 嘅 artifact)。

### 4.4 其他改動

- `docs/MANIFEST_SCHEMA.md`:`speaker_id` 段落更新(format、來源、穩定性警告);新增
  `ref_audio` 欄位嘅完整 Field Reference。
- `tests/test_manifest_node.py`:5 個新 `_assign_ref_audio()` unit test(配對、ring、
  singleton 省略、`_unk` 跳過、唔跨 speaker 配對)。
- `tests/test_catalog.py`:`test_manifest_build_matches_expected_corpus_totals` 嘅
  `BASELINE_SPEAKERS` 由 8718 更新做 11419(count/tier baseline 冇變)。

---

## 5. 冇做嘅嘢(刻意)

- **(a) sidecar contract**:唔採用,原因見 §2.2/§3。canto-tts 而家可以直接用 `ref_audio`
  嘅 audio_path,唔使再靠 `.embed.npy`。
- **`speaker_conf` 欄位(選項 (b))**:未加。`speaker_id` 而家個 `_unk` fallback 已經跌到
  0.003%,已經係一個夠清晰嘅 confidence signal(`speaker_id.endswith("_unk")`),另加一個
  專門欄位意義不大,冇喺呢輪一齊做。
- **Global(跨 source)speaker 去重**:未做,`docs/MANIFEST_SCHEMA.md` 一路都有記低呢個係
  未來可能要做嘅嘢,呢次冇擴大範圍。
