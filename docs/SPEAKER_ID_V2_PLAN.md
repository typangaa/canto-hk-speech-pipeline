# Speaker ID v2 — diarization backfill、雙 speaker_id 欄位、重新校準

> **狀態**:Phase A(A1–A6)+ Phase B + Phase C 全部 DONE 2026-07-29。
> **覆蓋**:`pending_task.md` T42(Stage 1b fragmentation,已於 A6 done)+ 由 T42 調查引伸出嚟嘅
> 三個新發現。
> **前置**:T39 Phase 1/2(recording linkage、兩段式 clustering)、T40(雙 threshold)已 landed。
> **唔覆蓋**:T41(5 個 over-merge speaker 嘅 targeted re-cluster)—— 見 §7,A6 之後 speaker_id
> 全部重新分配,T41 嘅 speaker_id 已經 stale,要重新量度先再做(`pending_task.md` T41 2026-07-29
> update)。
>
> **Phase A 結果(§4 A6 驗收指標,完整數字見 `DECISIONS.md` 2026-07-29):** A4 GPU 重新
> diarize 8,848 個 raw_id;A5(`pipeline/tools/backfill_segment_turns.py`)backfill 747,597/
> 797,406(93.8%)個 segment 嘅 `segment_turns`;A6 全 corpus 重跑 `speaker.cluster`,
> untagged podcast episode distinct `speaker_id` p50/p90/max **7/23/50 → 4/7/16**。未完全
> 跌到 soft target(1–3),但冇觸發 plan 寫明嘅 abort 條件(p50 > 5)。**Owner decision
> 2026-07-29:接受 4 為合理數值,繼續去 Phase B。** 全 corpus distinct speaker_id 總數
> 21,930 → 21,943(幾乎冇變),原因未完全確認(有可能係兩種相反修正互相抵消),詳見
> DECISIONS.md,冇再深挖。

---

## 1. 外部 best practice 調查(2026-07-27)

### 1.1 WenetSpeech-Yue(21,800h 粵語 corpus)根本冇做 global speaker ID

> "Using pyannote toolkit for speaker diarization... assigning **local speaker labels to short
> audio segments from the same source**" —— arXiv 2509.03959 §Speaker Attributes Annotation

佢哋六個 module 嘅 pipeline(Audio Collection → Speaker Attributes → Quality → ASR →
Text Postproc → ROVER voting)入面,`speaker_id` 嘅語義係「**呢個 recording 入面嘅第 N 個
人**」。冇 cross-recording linking、冇 embedding AHC、冇 global identity。Age/gender 用
Vox-Profile,SNR 用 Brouhaha,MOS 用 DNSMOS。

**Emilia-Pipe(101k 小時,最多人用嘅開源 TTS 前處理 pipeline)一模一樣**:pyannote 3.1
diarization 純粹係用嚟*保證每個 segment 單人*,跟住 Silero-VAD 切 3–30 秒。Diarization
唔係用嚟建立跨檔案身份。

> ⚠️ Constraint 2 澄清:呢節只係參考佢哋**公開發表嘅方法論**。冇、亦唔會攞 WenetSpeech-Yue
> 嘅 dataset、audio、metadata 或者 code。

**對我哋嘅意義**:業界兩個最大規模嘅同類 pipeline 都係「**用 diarization 做 recording 內部
分人**」。我哋而家 Stage 1b 係「**用 embedding clustering 頂替 diarization**」—— 呢個係
T42 fragmentation 嘅結構性成因,唔係 threshold 調唔啱。

### 1.2 如果真係要 global linking,業界慣例係極度保守

ParsVoice(Persian TTS corpus,有做 global linking)嘅做法:local cluster **centroid** 之間
pairwise cosine → AHC average linkage → **threshold 0.85**,而且**只喺兩邊合共 ≥100 segments
先接受 merge**。

我哋而家 `STAGE2_MERGE_COSINE = 0.688`,冇 min-segment gate。呢個直接對應 T41 觀察到嘅
over-merge。

### 1.3 我哋個 ECAPA 有 domain mismatch

`speechbrain/spkrec-ecapa-voxceleb` 係**純 VoxCeleb(英文為主)**訓練。公開基準:

| Model | VoxCeleb1-O EER | CN-Celeb(中文)EER |
|---|---|---|
| CAM++ | 0.73% | **6.78%** |
| ERes2NetV2 | 0.61%(full)/ 0.98%(3s)/ 1.48%(2s) | — |
| ECAPA-TDNN (VoxCeleb-only) | ~1.0% | 一般 12–14% |

中文 domain 難咗約 9–10 倍。我哋 probe 量到 **segment-space EER 5.92%** 同呢個 pattern 完全
吻合 —— **唔係 clustering 差,係 embedding 喺粵語上本身就係咁噪**。冇一個 threshold 救得返
一個 EER 5.92% 嘅 metric。

阿里 [3D-Speaker](https://github.com/modelscope/3D-Speaker) 有專為中文、**200k speaker**
訓練嘅 checkpoint:`iic/speech_eres2netv2_sv_zh-cn_16k-common`(最準)、
`iic/speech_campplus_sv_zh-cn_16k-common`(快、競爭力強)。→ Phase D。

---

## 2. Live-catalog 發現(2026-07-27 實測,唔係引用舊文件)

### 2.1 T42 嘅 root cause 唔係「clustering 太噪」,係「diarization 從來冇行過」

| | recordings | segments |
|---|---:|---:|
| fully_untagged(`segment_turns` 一行都冇) | **8,582** | **861,630** |
| fully_tagged | 2,487 | 379,980 |

抽查 3 個唔同 source、唔同年份(2021 / 2026)嘅 legacy sidecar,**內容 100% 係
`SPEAKER_UNKNOWN`** —— `_scan_sidecar()` 會 drop 呢啲 tag,所以成個 recording 變 untagged。
即係當年舊 `scripts/03_segment.py` 對呢批檔案根本冇成功行過 diarization。

### 2.2 【新】YouTube 有 0 個 tagged recording — calibration trial set 結構性偏

| Source | untagged rec | tagged rec | untagged seg | tagged seg |
|---|---:|---:|---:|---:|
| youtube | 4,410 | **0** | 596,935 | **0** |
| podcast | 2,607 | 1,815 | 204,037 | 334,297 |
| rthk | 1,565 | 672 | 60,658 | 45,683 |

`speaker_calibration_probe` 嘅 trial set 由 `segment_turns` 抽 —— 即係
**現有嘅 `stage1_split_cosine` / `stage2_merge_cosine` 兩個 frozen 常數,係喺一個完全冇
YouTube 嘅樣本上量出嚟嘅**,而 YouTube 佔全 corpus segment 48%。呢個係一個之前冇記錄過嘅
calibration validity 問題,唔止係「數據唔夠多」。

Phase A 完成之後 trial set 由 2,487 → ~11,069 個 recording,而且首次含 YouTube。

### 2.3 【新】`diarization_turns` 有 142,825 行真 pyannote 輸出,但完全冇人用

`speaker.cluster` 嘅 `CLUSTER_LOAD_SQL` 只 join `segment_turns`,而 `segment_turns` 只由
legacy sidecar 經 `_scan_sidecar()` 寫。`diarization_turns`(439 個 raw_id)只俾
`segment.vad_cut` 用嚟切片。其中 **433 個 recording / 55,437 個 segment 屬於「untagged 但
已經有真 diarization 證據」** —— 呢批係零 GPU 成本嘅純接線工作。

### 2.4 【新】`segment.vad_cut` 喺手上攞住 speaker_tag 但掉咗佢

`pipeline/nodes/segment.py:906` `_cut_one()`:

```python
for turn_idx, t_start, t_end, speaker_tag in turns:      # ← speaker_tag 喺度
    vad_windows = _get_vad_segments_in_window(wav16, t_start, t_end)
    for v_start, v_end in vad_windows:                    # ← v_start/v_end 喺度
        ...
        segment_rows.append({ "id": seg_id, ..., "raw_id": raw_id })
        #                     ↑ turn_idx / speaker_tag / v_start / v_end 四樣全部冇寫
```

`segments` 表亦都**冇 `start_sec` / `end_sec` 欄位**(實測 `DESCRIBE segments` 確認)。所以
呢 433 個 recording 嘅時間資訊喺 catalog 同 sidecar 都攞唔返 —— 佢哋大部分**根本冇 legacy
sidecar**(抽查 5 個,4 個冇)。呢個係 §4 A1 要用 VAD replay 而唔係直接 SQL join 嘅原因。

### 2.5 GPU 成本(已實測,唔係估)

12 個檔案、3 個 source、5–39 分鐘,單張 RTX 4090:**RTF = 0.0100**(range 0.0095–0.0125),
model load 6.8s 一次。Untagged 總時長 **3,072.1 小時**。

→ **~30.7 GPU-h 單卡 / ~15.4h 兩張 4090 並行。**

---

## 3. 架構決定(owner,2026-07-27)

1. **manifest 同時出 `speaker_id_local` 同 `speaker_id_global`**,唔係二選一。canto-tts 自己
   揀用邊個,pipeline 唔代佢賭。
2. **Embedding model 升級(ECAPA → zh-cn)排喺 Phase A 之後**,睇返 A 改善幾多先決定。
3. **Threshold 取向 balanced**,用 ground truth 校 —— 但見 §6,ground truth 要先造出嚟。
4. **先寫 plan doc review,後 implement**(即本文件)。

### 3.1 兩個欄位嘅語義契約

| 欄位 | 語義 | 保證 | 來源 |
|---|---|---|---|
| `speaker_id_local` | `{recording_key}#{speaker_tag}` | **同一個 id ⇒ 同一個人**(high precision)。唔保證同一個人只有一個 id。 | diarization 直接輸出,無 clustering |
| `speaker_id_global` | `spk_NNNNNN` | Stage 2 linking 之後嘅跨檔案身份。High recall,但受 embedding EER 限制。 | 現有 `speakers.speaker_id` |

`speaker_id`(現有欄位)**保持不變 = `speaker_id_global`**,唔 break 任何現有 consumer。
`ref_audio` 揀 pool 嘅邏輯亦不變。新增嘅係 `speaker_id_local` 一個欄位。

---

## 4. Phase A — Diarization backfill(解決 T42)

### A1. 接返 `diarization_turns` → `segment_turns`(零 GPU,433 rec / 55,437 seg)

因為 §2.4:`segments` 冇時間欄位、呢批亦冇 sidecar,所以要**重放 VAD 去還原對應關係**,
而唔係 SQL time-join。

做法:對每個 raw_id 重跑 `_cut_one()` 嘅**純計數 loop**(讀 raw → 16k → 對每個 stored
`diarization_turns` turn 行 `_get_vad_segments_in_window()`),但**唔寫任何 audio**。因為
`n_seg` 係 monotonic counter,第 k 個通過所有 `MIN_DUR`/`MAX_DUR` gate 嘅 window 就係
`{stem}_seg{k:05d}.flac` —— 完全 deterministic。

**強制 guard(任何一項唔過就 skip 呢個 recording 並記錄,唔准估)**:
- replay 出嚟嘅 segment 數 == `raw_segments.n_segments`
- 每個 replay window 嘅 `dur` 同 `segments.duration_sec` 差 < 0.01s
- replay 出嚟嘅 seg id 全部喺 `segments` 搵到

新工具 `pipeline/tools/replay_vad_alignment.py`(read-mostly,只寫 `segment_turns`)。
CPU + Silero VAD,433 個檔案,估計 <30 分鐘。

> 呢個 guard 唔係形式主義:如果 `MIN_DUR`/`MAX_DUR` 常數自從當年切片之後改過,replay 就會
> 對唔上,而靜靜哋錯配 speaker_tag 比冇 tag 更差。

### A2. `segment.vad_cut` 直接寫 `segment_turns`(防止再發生)

`_cut_one()` 嘅 return 加 `turn_rows`,`run_segment_vad_cut()` 一齊 upsert 入
`segment_turns`。同時**加 `segments.start_sec` / `segments.end_sec` 兩個 additive 欄位**
(`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`,同 `cluster_id`/`gender` 一樣嘅 idiom),
新切片填,舊 row 留 NULL。

呢兩個欄位係 §2.4 個窿嘅根本修復 —— 之後任何時候想重新對齊 turn↔segment 都唔使再 replay。

### A3. `segment.diarize` 新 discovery predicate

而家:見到 legacy sidecar 就當永久完成(`provenance='legacy_reused'`),唔理 sidecar 入面
啲 tag 有冇用。要加一個 predicate 揀出「**有 sidecar 但 100% `SPEAKER_UNKNOWN`**」嘅
raw_id,標記成 `provenance='legacy_unusable'` 並重新排入 GPU 隊列。

判定用 `_scan_sidecar()` 現成邏輯:sidecar 存在但產生 0 條 `segment_turns` row ⇒ unusable。

### A4. GPU re-diarize(8,031 requeue + 4,142 fresh backlog = 12,173 個 raw_id,3,320.3h 已知)—— **DONE 2026-07-29**(8,848 diarized + 15 errors,89,680s,`run_id=segment_diarize_11a312d335ba`;細節見 DECISIONS.md 2026-07-29)

`pipe run segment.diarize` 兩張卡並行。**唔准同時行其他 GPU node**(CLAUDE.md gotcha:
per-device semaphore 唔公平)。輸出入 `diarization_turns`。

**唔可以重切 segment** —— 會撞 id / 覆蓋檔案。呢步只產生 turn 證據。

**2026-07-27 node optimization(落地前先做,見 §11.9)**:`DiarizeWorker.forward_batch` 兩個
改動 —— (a) resample 48k→16k 由 CPU 搬去 `self.device`,bit-exact,單檔慳 ~0.5-0.8s;
(b) 下一檔 disk read 用 background thread 同上一檔嘅 GPU forward pass overlap,單檔再慳
~0.7-1.2s。三檔真實資料(youtube 新聞 + podcast,20-30min 一檔)量到 serial 36.48s →
pipelined 31.62s,即 ~13% wall-time 改善;純 model RTF 量到 ≈0.0072-0.0075(舊估計
0.01 保守咗)。**單卡 12,173 檔 / 3,320.3h(+ fresh backlog 未知時長)預計 ≈24 GPU-h,
兩卡 ≈12h**——比原先 33.2h/16.6h 估計快。

### A5. Backfill `segment_turns`(~8,149 rec / ~806k seg)—— **DONE 2026-07-29**(8,035 raw_ids,
747,597/797,406 segments = 93.8% assigned;細節見 DECISIONS.md 2026-07-29)

呢批**有** legacy sidecar,而 sidecar JSONL 每行都有 `start_sec`/`end_sec`。所以用時間對齊
就得,唔使 VAD replay:

對每個 segment,搵同佢 `[start_sec, end_sec)` **重疊最多**嘅 `diarization_turns` turn,
overlap ratio ≥ 0.5 先 assign;唔夠就留 NULL(即繼續行 path 1b,唔硬塞)。

新工具 `pipeline/tools/backfill_segment_turns.py`。純 SQL + Python,冇 GPU。

> 用「overlap 最多 + ≥0.5 門檻」而唔係「中點落邊個 turn」,係因為舊 sidecar 嘅切點同新
> diarization 嘅 turn 邊界唔會完全對齊 —— 跨 turn 邊界嘅 segment 應該被 reject(留 NULL),
> 唔應該硬塞去其中一邊。呢個亦順帶做咗一次 constraint 5(單人 segment)嘅事後驗證:
> 記錄有幾多 % segment 因為跨邊界而 reject,寫入報告。

### A6. 重跑 `speaker.cluster` —— **DONE 2026-07-29**

全 corpus。1,241,586 segments → 21,943 speakers(119,648 groups),648s。Stage 2 因
119,648 groups > `STAGE2_MAX_GROUPS_EXACT=90000` 自動 fallback 去 per-source-then-cross-source
linking(§5 已預期嘅 fallback path,唔係 error)。

**驗收指標(對比 T40 之後嘅 baseline p50/p90/max = 7/23/50)**:
- untagged podcast episode 嘅 distinct `speaker_id` 中位數應該跌到 **1–3** —— **實測 4**,
  差一個單位未達標,但 p90/max 大幅改善(23→7、50→16)
- 全 corpus distinct `speaker_id` 由 21,930 顯著下跌 —— **實測 21,943,幾乎冇變**(原因未確認,
  詳見 DECISIONS.md)
- 如果中位數仍然 >5,即係 A 冇解決問題 → **停,報告,唔好直接跳去 Phase D 當補救** ——
  **4 < 5,未觸發呢條 abort 線**

**Owner decision 2026-07-29:接受 p50=4 為合理數值(「1–3」係 plan 寫嗰陣嘅假設,唔係實測
ground truth),唔再迭代 Stage 1b/2 threshold,直接進入 Phase B。** 完整推理同數字見
`DECISIONS.md` 2026-07-29 "Speaker ID v2 Phase A (A4–A6)"。

---

## 5. Phase B — 雙 speaker_id 欄位 —— **DONE 2026-07-29**

1. ✅ `manifest.py`:`MANIFEST_DISCOVER_SQL` 加 `LEFT JOIN segment_turns st`,輸出
   `speaker_id_local = s.recording_key || '#' || st.speaker_tag`,`st.speaker_tag` 為 NULL
   時輸出 NULL(**冇** fallback 去 global)。3 個新 test(`tests/test_manifest_node.py`),
   全套 `pytest` 652/652。
2. ✅ `docs/MANIFEST_SCHEMA.md` 加欄位定義(簡單風格,同其他欄位一致)+ 明確記錄呢個欄位係
   「No null values」呢條 JSONL format rule 嘅**唯一刻意例外**(owner decision 2026-07-29)。
3. ✅ 通知 canto-tts:`~/Documents/canto-tts/docs/SPEAKER_ID_LOCAL_HANDOFF.md`(新檔案)+
   `docs/CONTROL_CONSUMPTION_CONTRACT.md` 欄位表加一行。`ref_audio` 配對邏輯**冇改**,
   仍然用 global `speaker_id`(owner decision)。
4. ✅ Corpus-wide re-export(`pipe run manifest.export`,唔係 `manifest.build` ——
   **踩過一個坑:`manifest.build` 淨係 in-memory 計數,唔寫檔**,見下面 gotcha):699,164
   entries,**667,021(95.4%)有非-null `speaker_id_local`**。`pipe catalog verify` 17/17、
   `pipe run report.build` 10/10 criteria PASS(READY)。

> **Gotcha(2026-07-29 撞到)**:`pipe run manifest.build` 只喺 memory 度計、印個 summary,
> **唔會寫 `metadata/manifest.jsonl`**——第一次跑完之後查真實檔案,發現個新欄位完全冇出現,
> 先發現要用 `pipe run manifest.export` 先會真係寫檔。兩個 node 個名睇落好似,行為完全唔同,
> 落手改 manifest 相關嘢之前留意呢點。

---

## 6. Phase C — 重新校準(balanced)—— **DONE 2026-07-29**

### 6.1 現有 ground truth 唔夠 —— 要先造

`calibration_review` 實測:`verified` 198、`rejected` 73、`flagged` 4、`pending` 224。當中同
speaker 有關嘅只有 **`not_single_speaker` 17 條 + `wrong_speaker_id` 1 條 = 18 條**。
18 條**唔可能**校到一個 threshold。

### 6.2 但 Phase A 順手解決咗大部分

`speaker_calibration_probe` 嘅 trial set 係 **label-free** 嘅:genuine = 同一個
recording-speaker 嘅 segment 隨機兩半各自 pool;impostor = 同一個 recording 入面兩個唔同
`speaker_tag`。呢個唔需要人手標註 —— **只需要 `segment_turns` 有 tag**。

所以 Phase A 完成 = trial set 由 2,487 → ~11,069 個 recording,**而且首次包含 YouTube**
(§2.2)。呢個係真正嘅 balanced 校準基礎,唔使開新一輪人手 QA。

### 6.3 但 Stage 2 嘅 gap 依然存在,要老實講

Probe 個 docstring 自己寫住:

> "both sides come from WITHIN one recording... OPTIMISTIC for genuine pairs — real
> cross-recording same-speaker scores are lower... Closing that gap needs cross-recording
> genuine labels, which only `calibrate serve`'s speaker cross-check can supply."

即係 **Stage 2 (`stage2_merge_cosine`) 永遠冇辦法純靠 label-free trial set 校準**。兩個
選擇,建議 (a):

- **(a) 對 Stage 2 用 ParsVoice 慣例(保守先驗)**:threshold 收去 0.80、加 min-segment
  gate(兩邊合共 ≥100 segments 先准 merge)。承認呢個係 under-merge 偏向,寫入 DECISIONS。
- (b) 開一輪 `calibrate serve` speaker cross-check,收 200–300 條 cross-recording 人手
  judgment 再校。準,但要 owner 花時間。

Stage 1(`stage1_split_cosine`)照 6.2 用擴大咗嘅 trial set 重新量,呢個係真 balanced。

### 6.4 產出

`metadata/labels/speaker_calibration.json` bump 到 v3,`supersedes` block 記低 v2 嘅
YouTube-absent 偏差同新舊數字對比。

### 6.5 實測結果 + owner 決定(2026-07-29)

Stage 1 重新量(6.2,真 balanced,冇爭議):segment-level EER 6.05% → **3.43%**
(threshold 0.461 → **0.479**)。落地,corpus-wide 生效。

Stage 2 owner 先揀 (a)(threshold 0.80 + min-segment gate ≥100),兩樣都落地並全 corpus
測試,結果同預期差好遠:

| 方案 | threshold | min-seg gate | 全 corpus speaker 總數 | vs T40/A6(21,943) |
|---|---|---|---|---|
| A6 baseline | 0.688 | 冇 | 21,943 | — |
| 淨 threshold | **0.80** | 冇 | 31,494 | +43.5% |
| threshold + gate=5 | 0.80 | 5 | 37,769 | +72.1% |
| threshold + gate=10 | 0.80 | 10 | 45,032 | +105.3% |
| threshold + gate=30 | 0.80 | 30 | 54,027 | +146.2% |
| threshold + gate=100(plan 字面) | 0.80 | 100 | 61,004 | +178.0% |

Gate 門檻值同 speaker 總數幾乎線性上升,**冇一個 sweet spot**——即使 gate=5(理論上好寬鬆)
都已經令 speaker 數 +72%。根因:final cluster size 分布顯示 97–99% 嘅 speaker 本身
lifetime segment 數就少過 100(甚至少過 30),唔關佢跨幾多個 recording 出現——min-segment
gate 對呢個 corpus(大部分 speaker 都係低 airtime 嘅 guest/來電者)嚟講表現得似一個近乎
binary 嘅開關,唔係一個可以微調嘅 calibration 參數。Podcast 嘅 acceptance metric(4.A6 用
嗰個)喺全部 6 個方案都係 4/7/23~26 幾乎冇變——呢個 metric 量嘅係 Stage 1b 效應,同 Stage 2
完全獨立,對呢次嘅問題完全冇偵測力。

**Owner 最終決定**:淨係採用 threshold=0.80(21,943 → 31,494,+43.5%),**min-segment gate
完全 revert**(code、test、calibration JSON 欄位全部移除,`pipeline/nodes/speaker.py` 保留一段
comment 記低呢次實驗同 revert 原因)。全 corpus 重新 `speaker.cluster`,manifest re-export:
699,164 entries(count/hours/tier 分布不變,純 speaker_id 重新分配),manifest-eligible
speakers 6,937 → **10,504**。`pipe catalog verify` 17/17 PASS,`report.build` 10/10 PASS,
overall=READY。完整 6 點比較表 + 診斷細節見 `DECISIONS.md` 2026-07-29。

---

## 7. Phase D — Embedding model 升級(deferred,A 之後決定)

觸發條件:Phase A 做完、重新量度之後,**如果** Stage 2 EER 仍然係瓶頸(pooled group space
EER 明顯 > 1%),先做。

- 候選:`iic/speech_eres2netv2_sv_zh-cn_16k-common`(準)vs `iic/speech_campplus_sv_zh-cn_16k-common`(快)
- 成本:re-embed 1,241,610 個 segment。CAM++ 好快,估計比 A4 平。
- 影響面:`speaker_embeddings.embedding` 維度可能唔再係 `FLOAT[192]` → schema 改動 +
  `.embed.npy` sidecar 契約 + 兩個 threshold 全部要重新校
- **T41 應該喺呢步之後先重做** —— 而家嗰 5 個 over-merge speaker 嘅 gap 係用舊 embedding
  量嘅,換 model 之後個 list 會唔同

---

## 8. 風險同 rollback

| 風險 | 緩解 |
|---|---|
| A1 VAD replay 對錯 → 靜靜哋錯配 speaker_tag | §4 A1 三重 guard,任何一項唔過就 skip 唔估 |
| A4 佔用兩張卡 ~15h | 唔好同其他 GPU node 交錯行;分批 by source,可中斷續行 |
| A5 overlap 對齊令好多 segment 留 NULL | 先 `--limit` 小樣本量 assign rate,<70% 就停低檢討門檻 |
| A6 之後 `speaker_id` 大變 → canto-tts 現有 checkpoint 嘅 speaker 分佈變咗 | Phase B 嘅 `speaker_id_local` 係穩定嘅;先通知 canto-tts 再重跑 manifest |
| 全部改完發現冇改善 | 每一步獨立 commit;`speaker.cluster` 本身係冪等重算,rollback = 還原 calibration json + 重跑 |

DuckDB 現有 backup `metadata/corpus.duckdb.pre_t39_phase2_pilot_backup`(5.4GB)保留到本 plan
完成為止,唔好喺呢個 plan 執行期間刪。

---

## 9. 驗收

1. `pipe catalog verify` 通過(A6 前後各一次)
2. 全 `pytest tests/` 通過(現時 baseline 619 passed)
3. untagged recording 嘅 distinct `speaker_id` p50 ≤ 3(§4 A6)
4. `manifest.build` 出到 `speaker_id_local`,NULL 比例有記錄
5. `speaker_calibration_probe` 重跑,v3 數字含 YouTube
6. `DECISIONS.md` 新 section + `pending_task.md` T42 移去 Done

---

## 10. 建議執行次序

```
A1 (零 GPU,433 rec)  →  驗證 replay guard 全過
A2 (code,防再發生)   →  pytest
A3 (discovery)        →  --limit 5 smoke
A4 (GPU ~15h)          →  分 source 批次
A5 (backfill)          →  先 --limit 量 assign rate
A6 (re-cluster)        →  §4 A6 驗收指標 ← 決策點
B  (雙欄位)            →  通知 canto-tts
C  (recalibrate v3)    →  §6.3 揀 (a) 或 (b)
────────── 以上完成先評估 D ──────────
D  (embedding 升級)    →  之後先重做 T41
```

A1 可以即刻做而且完全安全(零 GPU、只寫 `segment_turns`、有 guard),同時佢係 A5 對齊邏輯
嘅一次真實演練。建議由 A1 開始。

---

## 11. Addendum(2026-07-27)—— workflow 調查 + owner review 修正

一個 4-agent read-only workflow(對 A1/A2/A3/A5 各一個 spec agent + 3 個 adversarial verify
lens)加上一輪 live-catalog 手動查證,推翻/收窄咗 §4 幾個假設。**§4 本身冇改**(保留做歷史
記錄),呢度係實際執行嘅版本。

### 11.1 🔴 A3 原本嘅寫法有 data-destruction hazard,而且 `pipe catalog verify` 捉唔到

`VAD_CUT_DISCOVER_SQL`(`segment.py:846-852`)嘅唯一 gate 係 `rs.raw_id IS NULL`(`raw_segments`
row 存在與否)——冇 provenance check,冇「呢個 raw_id 已經有 segments」check,`_vad_cut_one()`
嘅 `sf.write()` 亦係無條件覆寫。§4 A3 話「標記成 `legacy_unusable` 並重新排入 GPU 隊列」,但
`DIARIZE_DISCOVER_SQL` gate 係 `rs.raw_id IS NULL AND dt.raw_id IS NULL`——要 re-queue 就一定
要放寬呢個條件。如果用最直覺嘅做法(`DELETE FROM raw_segments`)去「重新排隊」,`segment.vad_cut`
下一次行就會**重切 806k 個 segment、覆寫 FLAC、撞 id**,而 `verify.py:51-61` 對 `segments` 只做
floor-only check(唔驗 ceiling、唔驗 provenance),驗收會顯示全部通過。

**修正,by-construction,唔靠 convention:**
1. A3 永遠用 `UPDATE raw_segments SET provenance='legacy_unusable'`,**絕不 DELETE**。
2. `VAD_CUT_DISCOVER_SQL` 加第二層防線,同 `raw_segments` 狀態完全獨立:
   ```sql
   AND NOT EXISTS (SELECT 1 FROM segments s WHERE s.raw_id = dt.raw_id)
   ```
   呢條 anti-join 令 `segment.vad_cut` 喺結構上不可能重切一個已經有 `segments` row 嘅
   `raw_id`,唔理 `raw_segments` 點樣被改。

### 11.2 🔴 `_check_legacy_sidecar()` 數行數,唔數 usable tag —— 一定要一齊改

`segment.py:360-379` 淨係數 JSONL 行數。如果唔改,`run_segment_diarize` Phase 2 會喺 A3 之後
下一次行的時候,**再次**將 A3 目標見到 sidecar 就標返做 `legacy_reused`,靜靜哋抵消 A3。改法:
判斷「呢個 sidecar 產生咗 0 條 usable `segment_turns` row」,直接複用 `recording_turns_scan`
(下面 §11.3)嚟判斷,唔使重新掃 sidecar。

### 11.3 🟢 `recording_turns_scan` 表已經存在,A3/A5 唔使重新掃 sidecar

`schema.sql:571-585`:`recording_key, sidecar_found, n_tagged_segments, n_distinct_tags,
provenance`。`provenance='no_real_tags'` 就係「有 sidecar 但 0 個 usable tag」嘅現成標記。
A3/A5 嘅 discovery 應該直接 join 呢個表,唔使新寫 I/O rescan 邏輯。

### 11.4 A3 實際目標:**8,031 個 raw_id**(2026-07-27 修正 raw_id backfill 之後嘅準確數字)

**必須經 `segments.raw_id` 做 join,唔可以由 `raw_files.wav_path` 重新推導
`recording_key`**——兩者喺部分檔案改名/重編碼之後會唔一致,直接推導會產生大量假陽性
「孤兒」(見 §11.5)。準確 predicate:

```sql
SELECT DISTINCT rs.raw_id
FROM raw_segments rs
JOIN segments s ON s.raw_id = rs.raw_id
JOIN recording_turns_scan rts ON rts.recording_key = s.recording_key
WHERE rs.provenance = 'legacy_reused' AND rts.provenance = 'no_real_tags'
```

實測(2026-07-27,raw_id backfill 修正之後):**8,031 個 raw_id**,對應現存 1,787.3 segment-h,
原始音訊 **3,320.3 小時**待重新 diarize。RTF 0.0100 → **~33.2 GPU-h 單卡 / ~16.6h 兩張
4090**(比 §2.5/§4 A4 原本嘅 30.7h/15.4h 微升,因為修正後嘅 population 更完整,唔係估錯)。

### 11.5 🟢 順手發現並修咗一個 corpus-wide、獨立於 T42 嘅 `RAW_ID_BACKFILL_SQL` bug

原查 846 個「`no_real_tags` 但冇 `raw_files` row」嘅孤兒(§2.4 遺留問題),結果 **836 個係假陽性**
——由查詢方法(由 `wav_path` 重推 `recording_key`)造成,唔係真數據缺口。但過程中發現
`speaker.py:1493` 嘅 `RAW_ID_BACKFILL_SQL` 本身有個已存在但未被發現嘅 bug:用
`regexp_extract(recording_key, '[^_]+$')` 淨係攞最後一個底線之後嘅字串,但 YouTube video id
(base64url 字元集)成日自己帶底線(4,436 個 youtube raw_id 入面 640 個/14.4% 有底線),令
`recording_key` 尾巴帶底線嘅 raw_id 被截斷、永遠配唔中,`segments.raw_id` 因而永久 NULL——
呢個 bug 影響**全 corpus**,唔止 T42 嘅 untagged cohort。原本嘅 code comment 已經知道呢個
限制(「~92% resolvable... 唔影響 T39,recording_key 先係 authoritative」),但而家 A3 依賴
`raw_id` 去接觸 `raw_files.wav_path`,呢個限制第一次變成 load-bearing。

**已修正並執行**(owner approved,2026-07-27):SQL 改用 `ends_with(recording_key, '_' ||
raw_id)` 配 `source` 限定(實測全 corpus 零 join 碰撞),`RAW_ID_BACKFILL_SQL` 已經改咗
code 並喺 live catalog 行過一次:**89,246 個 segment 嘅 `raw_id` 由 NULL 追返**(90,501 →
1,255)。

### 11.6 剩低 11 個真正孤兒 —— 已知限制,擱置

修正 backfill 之後,`segments.raw_id` 仲係 NULL 嘅**淨係得 11 個 recording_key**,全部
YouTube TVB 新聞(2025-11-18 至 2025-12-20),`recording_key` 尾巴係 `.orig`(例如
`xmi9tfLFGLc.orig`)。原始音訊(`.orig.wav` + `.webm`)、segments、embedding 全部仲喺磁碟度,
但 **`raw_files` 表完全冇對應 row**——`.orig` 呢個額外 token 令任何 suffix-match 都配唔中。
Owner decision:擱置,唔阻住 A3/A4;之後有時間先查點解冇 ingest 過。呢 11 個 recording 會
繼續行 path 1b,係已知限制,唔係本 plan 嘅責任範圍。

### 11.7 🟢 A1 replay 前提喺真實資料上驗證咗

`get_speech_timestamps()` 每次 call 開頭都 `model.reset_states()`(`utils_vad.py:314`)—— VAD
狀態唔會跨 call 漏出,`_get_vad_model()` 嘅 `threading.local()` 隔離係 concurrency-safety fix
(2026-07-03 segfault),唔係 determinism fix,兩者獨立。12 個 recording(跨 3 個
`segmented_at` 批次、3 種容器格式 .flac/.mp3/.m4a)實測 replay:segment 數、每個 duration
全部 bit-exact 對得上 stored 值。`TARGET_SR`/`VAD_SR`/`MIN_DUR`/`MAX_DUR`/VAD hyperparameter
自 2026-07-03 引入之後從未改過(`git log -p` 確認)。

**候選集精確化**:439 個 raw_id 有 `diarization_turns`,其中 6 個 `n_segments=0`(全部窗口
唔夠 MIN_DUR),4 個(2026-07-04 批次)係 VAD-only fallback 產生嘅單一 `SPEAKER_UNKNOWN`
turn——`segment_turns` 契約禁止呢個值,呢 4 個必須產生零 row。**實際淨產出:429 個
recording / 55,406 個 segment**(唔係 §4 A1 講嘅 433/55,437)。

**額外守則**:唔准 `torch.hub.load(..., force_reload=True)`——hub cache 靠 mtime 唔靠 git
track,force reload 會靜靜哋換咗個新 silero master 令 replay 前提失效。

### 11.8 owner 已拍板嘅執行細節

- **A5 overlap 門檻**:0.5(高覆蓋,~90% 模擬派到 tag),但 `segment_turns` 額外加一欄標
  低信心(`overlap_ratio < 0.7` 嘅 row),令 filter/quality 層之後可以再揀用唔用。
- **`segments.start_sec`/`end_sec`**:A1、A2、A5 一次過 backfill 全 corpus(唔止新切片)。
- **A4 排程**:A1–A3 code + test 落完先再問一次先開 GPU。**2026-07-27:A1-A3 已完成並喺
  live catalog 驗證(見 §11.7/A1 執行結果),再問咗一次,owner 話「proceed to A4,但先
  optimize 個 diarize node」**——即 §11.9。

### 11.9 🟢 A4 開跑前:`DiarizeWorker` node optimization(2026-07-27)

跑 12,173 檔全量之前,先用真實資料量咗 `pipeline/nodes/segment.py` 嘅
`DiarizeWorker.forward_batch` serial critical path 邊部分慢,先至決定值唔值得優化:

**量到嘅數字**(3 個真實 raw_id,youtube 新聞 + podcast,20-30min 一檔):
- `sf.read`(disk decode) ≈ 0.7-1.2s / 檔
- CPU `torchaudio.transforms.Resample`(48k→16k)≈ 0.5-0.8s / 檔 —— 其中構建 FIR
  filter 得 ~0.2ms(忽略不計),成本全部喺「apply 呢步」
- pyannote model forward(GPU)≈ 9-13s / 檔,RTF ≈ 0.0072-0.0073

即 CPU-side(read+resample)佔咗 model 時間嘅 ~13-16%,而且完全 serial(冇同 GPU compute
overlap)。兩個改動,**都驗證咗結果 bit-exact,先落 code**:

1. **Resample 搬去 GPU**:`self._resampler16` 喺 `load_model()` cache 一份、`.to(self.device)`,
   直接喺 `self.device` 上 apply。驗證:CPU vs GPU resample 喺同一段 60s 隨機音訊上
   `max abs diff = 0.0`(bit-exact,linear FIR conv 兩邊都係 fp32 deterministic);全 pipeline
   跑落去(resample+pyannote)喺一個真實 20min 檔上,turn 輸出(238 個 turn)完全一致。
   單檔 apply 耗時 0.7s(CPU)→ 0.02-0.09s(GPU,連 host→device transfer)。
2. **Disk read 同 GPU compute overlap**:`forward_batch` 用一條 `ThreadPoolExecutor(max_workers=1)`
   background thread prefetch 下一檔嘅 `sf.read`+mono-mixdown,喺主 thread 跑緊上一檔嘅
   GPU resample+pyannote forward pass 嗰陣同時進行。Prefetch schedule 喺 `fut.result()`
   blocking 之前,確保某一檔 read 失敗都唔會漏咗下一檔嘅 prefetch。VAD-only fallback
   path(pyannote 401/403 gated)一樣要有 `self._resampler16`,所以 cache 咗喺 pipeline
   load 嘗試**之前**,唔係之後。

**端到端驗證**:同一 3 個真實檔,serial baseline 36.48s → pipelined+GPU-resample 31.62s
(~13% wall-time 改善),turn 數量完全一致(294/238/118),`tests/test_segment_node.py`
21 條全過,全套 `pytest tests/` 634 條全過(同優化前一致,冇 regression)。純 model RTF
量到 ≈0.0072,比 §2.5 原先估計嘅 0.0100 保守估計快 ~28%——A4 單卡 12,173 檔 3,320.3h+
預計由 33.2 GPU-h 落到 ≈24 GPU-h(兩卡 ≈12h)。

**冇做嘅優化(評估咗,唔值得)**:pyannote 3.1 config.yaml 本身已經
`segmentation_batch_size=32`/`embedding_batch_size=32`(唔係 class default 嘅 1),
GPU 內部窗口批次已經開咗,冇額外空間;`torchaudio.Resample` 構建對象本身得 0.2ms,cache
構建唔係重點,重點喺搬去 GPU apply。多 worker 共用一張physical GPU(靠 `--devices
cuda:0,cuda:0` 開兩個 process)會撞 `PoolRegistry.register()` 嘅 pool-name 去重
(`KeyError`),框架層唔支援,超出「optimize node」呢個 scope,冇做。

### 11.10 🔴 A4 正式 run 落網 ~10 分鐘就捉到:`DiarizeWorker` 完全冇 ffmpeg fallback

Optimization 落咗 code、smoke test(10 檔,單一 GPU)、`pytest`、`catalog verify` 都過咗
之後,兩卡正式全量 launch。跑咗 ~10 分鐘、845 個 raw_id 處理咗,**659 個 fail**
(`diarization failed or zero turns`)——即時停低查。

**根因**:`DiarizeWorker.forward_batch` 一直(喺 §11.9 optimization 之前已經係咁)直接叫
`soundfile.read()`,冇任何 fallback。但 `ingest.download` 嘅 2026-07-04 native-container
policy 令 rthk/部分 podcast 嘅 raw file 係 m4a/mp4/webm(AAC/opus),libsndfile 開唔到
(`Error opening ...: Format not recognised.`)。呢個 gap 一直都喺度,只不過 A4 之前呢個
node 未試過喺全 rthk backlog(2,113 個 raw_id,而家先第一次批量跑)上大規模跑過,所以一直
冇人發現。**`segment.vad_cut`(`_vad_cut_one`)老早已經用 `pipeline/audio/bus.py` 嘅
`decode()` 解決咗呢個問題(2026-07-05 引入,ffmpeg pipe fallback)——`DiarizeWorker` 純粹
冇跟到同一個 pattern。**

失敗分佈(呢個 run 嘅 `task_runs.status='error'` 659 行,join `raw_files`):
`m4a`=574、`mp4`=59、`webm`=22、`mp3`=4;`source`:`rthk`=653、`podcast`=6。

**修法**:`bus.py` 加一個公開函數 `read_native(path) -> (array, native_sr)`——同
`decode()`/`decode_multi()` 用緊嗰個 `_read()`(ffmpeg fallback)一樣,但**唔做** `bus`
自己嗰個 soxr resample,咁樣先可以保住 §11.9 提到「用 torchaudio 唔用 soxr,同
`audio_to_16k()` 對齊」呢個原有設計決定。`DiarizeWorker._load48` 由 `sf.read()` 改用
`read_native()`,其餘(mono mixdown、48k 校正、GPU resample)完全不變。

**驗證**:直接攞返兩個真係 fail 咗嗰 run 入面嘅 rthk raw_id(`0cd8d49b`、`0d0adbf8`,
32kHz native m4a)用 `DiarizeWorker` 獨立測試,ffmpeg fallback 成功讀到、320 個/38 個
turn 正常產出;`tests/test_segment_node.py` 21 條、全套 `pytest tests/` 634 條全過;CLI
smoke test(單卡 20 檔,`--limit 20`)20/20 成功、0 error;`pipe catalog verify` 17 項全過。

**Requeue**:呢 659 個 `raw_segments` row(`provenance='diarize_failed'`, `n_segments=0`,
`raw_id` 精確用 `task_runs` 嘅 `run_id='segment_diarize_ffa377484783' AND status='error'`
鎖定)全部冇真實數據、冇 `segments` 依賴,DELETE 前逐一驗證咗(count/segments-join/
provenance 三個 sanity check 都乾淨)。DELETE 之後 `discover_diarize()` 重新見到呢 659 個
(佢地本身就係 requeue population 嘅一部分,`raw_segments.raw_id IS NULL` 令 anti-join 再
執到)。A4 v2 全量 run(兩卡)重新 launch,candidate 數上升到 12,789(fresh 4,801 +
requeue 7,988,rthk 2,113)。**呢個 run 之後被 §11.11 嘅 model 決定取代,冇跑完。**

### 11.11 🟢 A4 v2 跑緊嗰陣,owner 問「用緊邊個 diarization model」→ 轉用 community-1

A4 v2 啱啱 launch(2026-07-27 14:21)、跑咗 ~11 分鐘,owner 問而家用緊邊個 pyannote
model,順手叫查埋 `pyannote/speaker-diarization-community-1`(2026 年新 model)。查到:

**Benchmark(model card,legacy=3.1 vs community-1 DER)**:AliMeeting 24.5→20.3、RAMC
22.2→20.8、AISHELL-4 12.2→11.7、AMI(IHM/SDM)18.8→17.0 / 22.7→19.9——Chinese-domain
benchmark(AliMeeting、RAMC、AISHELL-4 都係普通話)改善最明顯,同呢個 corpus 已知嘅
embedding domain-mismatch 問題(VoxCeleb-trained embedding 喺 CN-Celeb 上 EER 差
~9-10x,§2 / Phase D)方向一致。REPERE(phase2)反而差咗(7.9→8.9),VoxConverse 打平
(11.2→11.2)——唔係全面贏,但對呢個 corpus 相關嘅 benchmark 全部贏。License CC-BY-4.0,
gate 早已 accept 咗(呢部機嘅 HF login 已經有 access),`pyannote.audio` 要求 4.0.0+
(裝緊嘅 4.0.4 啱好夠)。組件:segmentation(powerset)+ embedding(wespeaker)+
**VBxClustering + PLDA**(3.1 用緊嘅係 AgglomerativeClustering)。

**第一次量錯咗速度**:用 all-zero 靜音 warmup clip 直接測,RTF 由 3.1 嘅 0.0073 變
0.0148(~2倍慢)。查落去發現 all-zero warmup 令 pyannote 嘅「零 speaker 就早退」路徑
命中,embedding model 完全冇跑過,所以第一個真正檔案要孭起 embedding model 嘅一次性
CUDA kernel/cuDNN autotune compile 成本。**用真人聲(30s 真實 clip)warmup 之後重新
量,穩定態 RTF = 0.0076-0.0080,同 3.1 statistically 一樣**——嗰個一次性 compile 成本
淨係喺每個 GPU worker subprocess 出現一次(兩卡即係總共兩次),對 12,789 檔嘅 backlog
嚟講可以忽略。**即係話轉 model 幾乎冇速度代價**,原本畀 owner 嘅「~24h」估計係錯嘅,
更正做同 3.1 差唔多(~12h 兩卡)。

**落地**:`DiarizeWorker` 嘅 checkpoint 由 `pyannote/speaker-diarization-3.1` 改做
`pyannote/speaker-diarization-community-1`,§11.9(GPU resample + I/O prefetch)嘅
optimization 完全唔使改——兩個都係喺 `self.model(...)` 呼叫**之前**做嘅 model-agnostic
步驟。驗證:`tests/test_segment_node.py` 21 條、全套 `pytest` 634 條全過;真實 rthk m4a
(之前 §11.10 fail 嗰兩個)獨立測試,community-1 + ffmpeg fallback + GPU resample 一齊
work,291/38 個 turn 正常產出。

**已知小瑕疵(記錄,冇補救)**:A4 v2 用 3.1 跑咗 ~11 分鐘,216 個 raw_id 已經用 3.1
寫咗 `diarization_turns`(`run_id` = `segment_diarize_225f5bfad0ce`/`ffa377484783`/
`6e1d64d1910f`,187 個 fresh backlog + 30 個 legacy_unusable requeue,兩者都已經有
真實 `segments` 檔案喺 disk 上——`legacy_unusable` 本身就係「segments 老早存在,diarize
淨係補證據」嘅設計;fresh 嗰批查到 `raw_segments.provenance='segment_vad_cut'` 但
`segmented_at` 係 2026-07-11,同今日兜唔返——呢個時序矛盾冚查唔清成因,鑑於呢批
raw_id 本身都已經有真實 segments、唔可以重切,直接 DELETE 佢哋嘅 `diarization_turns`
嚟 replay community-1 冇實質意義,而且喺冇完全理解成因之前咁做風險大過著數,所以**冇
郁佢哋**)。`discover_diarize()` 兩個 branch 都要求 `dt.raw_id IS NULL`,呢 216 個已經有
`diarization_turns` 會自動被跳過,唔使額外處理——即係話成個 corpus 會有 216/12,789
(~1.7%)嘅 raw_id 用 3.1 診斷,其餘用 community-1,已知、可接受嘅小量不一致。

**A4 v3(community-1,兩卡)已經重新 launch**——呢次先至係「optimize 完再全速跑」嗰個
正式版本。

### 11.12 🔴 A4 v3 跑咗 ~40 分鐘,一個 GPU worker 死咗,拖埋成個 run 死

A4 v3 兩卡都跑得好順(97-99% util、~750+ 個 raw_id 處理咗、得一次 §11.9-類 transient batch
read 失敗、自己復原)。跑到 14:59 幾,cuda:0 個 worker subprocess 自己喺讀緊自己嘅 stdin
嗰陣 crash(`json.decoder.JSONDecodeError: Expecting value: line 1 column 1 (char 0)` 喺
`_worker_main_diarize` 嘅 `json.loads(line)`——`if not line: continue` guard 理應擋咗
真正嘅空行,呢個 race 嘅根本成因冇追到盡,懷疑係 stdin pipe 層面嘅罕見損壞,唔係 turn 數量
太大嗰個已知問題 (`worker.py` 嘅 `_STDOUT_LIMIT` 32MiB 修的係另一個方向:supervisor 讀
worker **輸出**個 turn 結果,唔關 worker 讀自己 input 嗰個方向事)。

**真正個問題唔係呢個 crash 本身,而係跟住嗰步**:`worker_loop()` 嘅 `send_task()` 原本喺
`try/except` 之外——個死咗嘅 worker 令下一個 `send_task()` 掟 `ConnectionResetError`,
呢個 exception 冇被捕捉,一路飛穿 `asyncio.gather()`(冇 `return_exceptions=True`),拖埋
**兩張卡**(唔止死咗嗰張)一齊崩潰,成個 process exit。cuda:1 個 worker subprocess 變咗
orphan(要手動 kill)。

**修法**(`pipeline/nodes/segment.py` 嘅 `run_segment_diarize.worker_loop`):
1. `send_task()` 搬入嚟同 `read_message()` 同一個 `try/except` 度——依家一但送去嗰個
   worker 嘅 IPC 有任何問題(send 或者 read),即刻:呢個 batch 標記做 error(冇寫任何
   `diarization_turns`/`raw_segments`,下次 `discover_diarize()` 自動重新見到,自癒),
   然後 `return`——**唔再試第二次去同一個已死嘅 handle**(原本行為係捕捉到 read 失敗、
   繼續 loop、下次再 send 先撞到 crash——即係一定會撞第二鑊)。
2. `worker_loop` return 之後,呢個 pool 唔再消耗 `queue`,但另一張卡嘅 `worker_loop`
   繼續喺同一個共用 `queue` 度攞嘢做——一張卡死咗,另一張卡自己接手剩低嘅 backlog,
   run 唔會因為一張卡死咗就成個停。
3. 最尾嗰個 `asyncio.gather(...)` 加 `return_exceptions=True` 做多一重防禦,exception
   由 log 記低,唔會再拖第二個 task 陪葬。

**冇做嘅嘢**:自動 respawn 死咗嗰個 worker(令另一張卡唔使孭晒剩低嘅工作)——依家嘅設計
係「一張卡死咗,得返一張卡跑到完」,如果之後 run 到中途再死多一張,總時間會拖長,但唔會
再整個 process 死。如果依個問題再出現,值得加 respawn 邏輯;暫時範圍內(先確保唔死唔漏)
已經夠。

**驗證**:`tests/test_segment_node.py` 21 條、全套 `pytest` 634 條全過;`pipe catalog
verify` 17 項全過。A4 v4(community-1 + worker 容錯,兩卡)重新 launch,兩張卡一開始就
96-97% util,健康。**呢個 crash 嘅根因喺 §11.13 先至真正查到,§11.12 嘅容錯設計係啱嘅
(冇容錯的話 v4 都會撞返 v3 嗰個「一張卡死拖埋兩張」問題),但唔係「唔會再死」——只係
「死咗唔會拖累成個 run」。**

### 11.13 🔴🟢 真正根因:pyannote VBx clustering 一句裸 `print()` 污染 JSONL protocol stream

A4 v4 跑咗 ~1h10min(761 個成功、GPU 96-99% util),又撞多次同一個 `Expecting value:
line 1 column 1 (char 0)` 錯誤(§11.12 嘅容錯接住咗,冇再拖死成個 run,但 gpu.0 個 pool
放棄咗,得返 gpu.1 頂硬上)。Owner 要求追查真正根因並修好,唔止滿足於容錯。

**追查**:`json.JSONDecodeError: Expecting value: line 1 column 1 (char 0)` 呢個訊息喺
`json.loads()` 遇到「開頭第一個字符已經唔係任何合法 JSON token」嘅字串會出現——包括一句
純英文句子。`worker.py` 嘅 `read_message()`(supervisor 讀 worker 嘅 stdout)得
`if not line:`(檢查真正 EOF)呢個 guard,冇 strip 之後再檢查是否得返 whitespace,亦都
冇檢查行嘅內容是否睇落似 JSON——一行純文字會直接餵入 `json.loads()`。反查
`pyannote.audio` 套件本身,喺 `pipeline/audio/utils/vbx.py:135`(VBx 演算法,
`VBxClustering.__call__` 內部 `cluster_vbx()` 會用到)搵到:

```python
if ii > 0 and ELBO - Li[-2][0] < epsilon:
    if ELBO - Li[-2][0] < 0:
        print("WARNING: Value of auxiliary function has decreased!")
    break
```

呢句係**裸 `print()`**,唔係 `logging`/`warnings.warn()`,直接寫落 process 嘅 stdout。
ELBO(variational Bayes 嘅 objective function)喺收斂前一個 iteration 輕微跌一跌係常見
數值現象,唔係罕見 edge case——同我哋喺 ~2 小時內撞咗兩次呢個頻率吻合。`AgglomerativeClustering`
(3.1 嘅 clustering 方法)完全唔行 VBx 呢條 code path,所以呢個問題**只喺轉咗 community-1
之後先出現**,同 §11.11 講嘅「轉 model 幾乎冇代價」呢個結論唔矛盾——呢個係 community-1
clustering 演算法本身嘅一個獨立、可以完全繞開嘅第三方 library 缺陷,唔係模型準確度或者
速度嘅 trade-off。

**驗證**:寫咗一個獨立 subprocess 測試,原原本本模擬 `vbx.py:135` 嗰句 print,喺
「未修」情況下(直接寫落 `sys.stdout`)証實會插入一行純文字去本來應該淨係 JSONL 嘅 stdout
stream。

**修法**(`pipeline/nodes/segment.py:_worker_main_diarize()`,唔改第三方 `pyannote`
套件本身——套件檔案會俾 `uv pip install --upgrade` 覆蓋,亦唔係我哋維護嘅代碼):
worker process 一開始(喺 construct `DiarizeWorker` 之前)就攞低真正嘅 `sys.stdout`
畀 `emit()` 專用,然後成個 process 生命週期永久將 `sys.stdout` 指去 `sys.stderr`。
`emit()` 之後淨係寫去嗰個攞低咗嘅真正 stdout reference,唔會受呢個全域 redirect 影響。
呢個做法同 `label_music.py` 度處理 `panns_inference` 直接印字落 stdout 嗰個做法同一個
class 嘅問題、同一個修法(該處係 load 嗰陣暫時 redirect 再還原;呢度因為污染源可以喺**任何
一次 inference** 觸發、唔止 load 嗰陣,所以做成永久 redirect)——順便替未來任何第三方
library(pyannote 定係第啲)嘅類似裸 print() 問題打咗底,唔使逐個追。

**驗證**:獨立 subprocess 測試,完全依樣畫葫蘆做咗個 fix 嘅技巧(攞低 real stdout、
redirect、再直接觸發 `vbx.py:135` 嗰句一模一樣嘅 print 文字),証實:真正 stdout 得返
兩行乾淨 JSONL(`{"type": "ready"}` / `{"type": "result", "ok": true}`),個 warning
文字準確咁去咗 stderr。`tests/test_segment_node.py` 21 條、全套 `pytest` 634 條全過
(喺殺咗 v4 釋放 DB write lock 之後重新驗證,之前一次因為 v4 仲攞住 lock 而見到 5 個
`test_catalog.py` 失敗純粹係並行寫入衝突,唔關呢個 code 改動事);`pipe catalog verify`
17 項全過。

**A4 v5(community-1 + worker 容錯 + stdout redirect 根治)已經重新 launch**,兩張卡
96-98% util。呢個先係真正解決咗根因嘅版本;§11.12 嘅容錯設計繼續保留,做第二重防線
(以防第啲未知嘅 library 都有類似問題)。
