# `ref_audio` + `speaker_id` source switch — response to canto-tts's normalization proposal

> **狀態**:調查 + 決策 + 實現全部完成 · 2026-07-25。
> §6 係追加回應 canto-tts 嘅 CPM(dynamic pairing)決定 —— 結論係 pipeline 唔需要再加欄位。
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

---

## 6. 追加回應 — canto-tts 嘅 CPM(dynamic pairing)決定,2026-07-25

收到 canto-tts `docs/VOICE_CLONE_RESTORATION_PLAN.md` §4「為何揀 CPM 而唔係現成 static
pairing」。canto-tts 側**已經實現咗**(commit `9bd2d79`,Phase 1 已跑完)。以下係 pipeline
側嘅核實結果同回應。**結論:CPM 唔需要 pipeline 加任何新欄位**,但有兩點事實要更正。

### 6.1 CPM 嘅原始動機同 §4 嘅描述有落差

CPM 出自 **VoiceStar**(arXiv 2505.19462,ACL Findings 2026)。原文嘅 CPM =
訓練時**有時做 continuation**(用 target 自己嘅前段做 prompt),**有時抽同 speaker 另一條
utterance** 做 reference prompt。主要動機係 **prosody disentanglement** —— 防止 model 將
「reference 把聲」同「reference 嗰句嘅語氣」纏埋一齊,因為 inference 時只想 clone 音色、
語氣要跟文本行。

§4 將 CPM 講成「每 epoch 重新 roll → ~5× 有效訓練訊號」,呢個係**次要**效果。實務影響有兩個:

1. Disentanglement 動機直接要求 ref **盡量 cross-recording**(唔同錄音 = 唔同 session /
   語氣 / 房間),唔淨係 cross-utterance。canto-tts `build_speaker_pairs.py:159-160` 已經有
   `prefer cross-recording`,方向啱 —— 只係佢喺 §4 冇被列為 CPM 嘅核心理由。
2. 佢哋 Phase 2 嘅實現係**純 prompt roll**,冇 VoiceStar 嗰個「Continuation」一半。即係
   嚴格嚟講係 *dynamic prompt sampling*,唔係完整 CPM。呢個唔係 bug,但如果 Phase 5 落到
   clone CER 11–12.5% 嘅中間帶,補返 continuation 分支係一個未動用嘅旋鈕。

### 6.2 §3 嘅 `_unk` 風險已經過時(但實際影響細過佢哋估)

§3 寫「⚠️ `_unk` 大桶 89,698 records(24.5%)」、風險登記「`_unk` 令 coverage 過低」、
Phase 1「coverage <60% 就停低 review」。呢啲全部基於**舊 manifest export**。2026-07-25
(§4.2)之後嘅實測:

| | 舊(v8 用嗰份) | 新 export(已喺 disk) |
|---|---|---|
| `_unk` records | 89,698(24.5%) | **24(0.003%)** |
| real speakers | 5,978 | **11,418** |

不過 Phase 1 實跑結果顯示呢個風險本來就冇兌現:train ref coverage **92.4%**
(`data/v9_clone/build_pairs_train.log`),遠高過 60% abort 線 —— 佢哋個 ECAPA cos ≥0.70
gate 喺 `_unk` 桶入面靠 `CAND_CAP=500` 隨機抽樣都撈得返大部分配對。

**所以建議唔好因為呢個而阻住 Phase 3。** 用新 manifest 重建 v8/v9 base 要重跑
`convert_corpus_to_moss` + encode(3.6GB encoded jsonl),成本唔細,而預期回報只係
coverage ~92% → ~97% 加 candidate pool 純度上升。合理定位係**Phase 5 fallback 嘅一支
旋鈕**:如果 clone CER 落喺 11–12.5% 嘅「再 anneal」帶,先至值得用新 manifest 重建;
如果一嚟就 ≤11%,慳返。

⚠️ 如果真係重建:`--threshold 0.70` 係對住**舊 clustering** 校準嘅,新 export 嘅
`speaker_id` 分組完全唔同(§4.3 breaking change),必須重跑
`scripts/calibrate_speaker_threshold.py`,唔可以照抄 0.70。

### 6.3 Pipeline 唔會加 `ref_candidates` 欄位

`ref_candidates` 係 `speaker_id` 嘅一個 **O(N) in-RAM group-by view**,唔係新資訊。
canto-tts `sft.py:477` 本身已經將全部 records load 晒落每個 rank 嘅 list,一個
`defaultdict(list)` 就砌到。Materialize 落 `metadata/manifest.jsonl`(而家 1.5GB)要付
**+11~17%(~130–240MB)**換零新資訊,唔抵。

新 export 實測嘅 pool 充足度:

| 量度 | 結果 |
|---|---|
| entries 屬於 ≥6 members 嘅 speaker(K=5 pool 填得滿) | **98.35%** |
| entries 屬於橫跨 ≥2 個唔同錄音嘅 speaker | **97.74%** |
| speaker 橫跨錄音數 | median 3,mean 10.4 |

### 6.4 `ref_audio` 嘅定位(保留,但唔係俾 CPM 用)

`ref_audio` 保留唔郁,定位寫入咗 `docs/MANIFEST_SCHEMA.md`:佢係**靜態單一 reference**,
俾「想要一條同 speaker clip、唔想自己做 pairing」嘅消費者用嘅方便預設值。CPM /
dynamic-pairing 消費者應該自己 group by `speaker_id`,唔好用呢個欄位 —— 佢正正就係 §4
批評緊嗰種 static pairing。

順帶一提實測:`ref_audio` 嘅配對入面 **88.90% 已經係 cross-recording**(唔係「隔離
segment 同一錄音」),所以佢做 static baseline 唔算差,但對 CPM 嚟講價值有限。

### 6.5 Pipeline **冇**可靠嘅 speaker confidence —— 請保留你哋自己個 gate

`speakers.centroid_cosine` 已經全 corpus 計咗,但 **T9(DECISIONS.md 2026-07-25)證實佢
分唔開好壞**:17 條人手確認 multi-speaker 嘅 segment 得 4 條(23.5%)跌落 0.75 以下,而
198 條人手 `verified` 嘅有 12 條(6.1%)反而跌穿 —— 兩個分佈嚴重重疊,搵唔到乾淨切點。
所以 pipeline **刻意唔出**呢個欄位落 manifest(出咗好易俾人當成可信 `speaker_conf` 用)。

實務結論:**唔好因為 `_unk` 跌到 0.003% 就拆走 `build_speaker_pairs.py` 個 ECAPA
cos ≥0.70 gate。** 我哋 cluster 乾淨咗好多,但**未證明夠純**;你哋嗰個 gate 應該留低做
獨立檢查。同樣道理,§7 風險登記入面「CPM 餵錯人把聲(唔 crash)」嘅 Phase 1/2 cosine
assert 係硬性要求 —— pipeline 側冇任何嘢可以替代佢。
