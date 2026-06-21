# 计划：多轮对话 Workflow 复用（省 token / credits）

状态：**提案（待 Phase 0 协议验证后决定是否实施）**
作者：DuoGate 维护
日期：2026-06-20

---

## 1. 问题

DuoGate 暴露的是**无状态**的 OpenAI/Anthropic 接口：客户端每轮都重发完整 `messages` 历史。
服务端当前把整段历史拍平成一个大 prompt，并**为每条消息新建一个 GitLab Duo workflow**：

- 拍平：[server.py](server.py) `_build_prompt_from_messages()` 把所有 message 拼成一个字符串。
- 新建：[duo_ws_client.py](duo_ws_client.py) `chat_stream()` → `_create_workflow()` 每次都 `createAiDuoWorkflow`，
  再通过 WS `startRequest` 把 `goal=整段历史` 发过去。

### 成本

GitLab Duo 按 credits 计费（与处理的 token 量正相关）。每轮重发完整历史意味着：

| 对话轮次 N | 当前累计输入量 | 复用后累计输入量 |
|-----------|--------------|----------------|
| 第 1 轮    | 1            | 1              |
| 第 N 轮    | ~N（重发前 N-1 轮 + 新消息）| ~1（只发新消息）|
| 累计       | O(N²)（1+2+…+N） | O(N)           |

长对话（编码助手、连续追问）浪费最明显：10 轮对话，输入 token 约 **2 倍**浪费；20 轮约 **2.x 倍**。

---

## 2. 关键洞察：Duo 的 chat workflow 本来就是多轮的

[duo_ws_client.py:355](duo_ws_client.py#L355) 在收到 `status == "INPUT_REQUIRED"` 时停止 ——
`INPUT_REQUIRED` 的字面含义就是“**workflow 正在等待用户的下一条输入**”。

且每个 checkpoint 的 `channel_values.ui_chat_log` 里**已经累积了完整对话**（user + agent 交替）
（见 `_latest_agent_text()`）。这说明 **GitLab 在 workflow 内部维护了会话状态**。

→ 强烈暗示：**保持同一个 `workflow_id`，后续只发新消息**，GitLab 就能续上上下文。
我们现在每轮新建 workflow，等于把 Duo 的多轮能力浪费了。

⚠️ 但这是**推断**，未实测。后续追加消息的**帧格式未知**（是再发一次 `startRequest`？
还是另一种帧？重连 WS 能否恢复 checkpoint？）—— 这是最大的不确定点，必须先验证。

---

## 3. 目标 / 非目标

**目标**
- 同一段对话续接时，每轮只向 GitLab 发送**新的用户消息**，而非完整历史。
- 对客户端**透明**：标准无状态 OpenAI 调用方式不变，无需客户端改造。
- 安全回退：任何复用失败都退回当前“新建 workflow + 全量历史”路径，绝不让对话出错。

**非目标**
- 不实现服务端持久化会话（重启即丢，内存态即可）。
- 不改变对外 API 形态。
- 不追求 100% 复用命中（命中不了就回退，正确性优先）。

---

## 4. 设计

### 4.1 会话映射（无状态客户端 → 持久 workflow）

需要把“客户端的一段对话”映射到一个 `workflow_id`。两种 key 来源：

1. **显式**：请求带 `conversation_id`（[server.py](server.py) `ChatCompletionRequest` 已有该字段，目前忽略）。
   优先用它。适合自有客户端。
2. **隐式（前缀指纹）**：对 `messages[:-1]`（即除最后一条新消息外的历史）做稳定哈希作为 key。
   续接同一对话时，前缀相同 → 命中同一 workflow。让无状态的 OpenAI 客户端**零改造**复用。

### 4.2 会话存储（内存态）

```
session_key -> {
    workflow_id, namespace_id, account_id,
    agent_msg_count,      # 已产出的 agent 消息数，用于流式去重
    created_at, last_used_at,
    lock,                 # 每会话 asyncio.Lock，防同一会话并发串话
}
```

- TTL 驱逐（如 30 分钟空闲）+ 容量上限（LRU）。GitLab 侧 workflow 也可能过期。
- **账号绑定**：workflow 属于创建它的账号 namespace，续接必须用**同一账号**。
  若该账号进入 cooldown/invalid → 放弃复用，回退新建（换账号 + 全量历史）。

### 4.3 请求流程（改 `_generate_text` / `duo_ws_client`）

```
key = conversation_id 或 hash(messages[:-1])
sess = store.get(key)
if sess 且 账号可用 且 workflow 未过期:
    new_msg = messages[-1]                 # 只取新消息
    text = duo.continue_chat(workflow_id, new_msg)   # 复用路径
    若失败 → 删除 sess，落到 else
else:
    text = 当前全量路径（新建 workflow + 拍平历史）
    store.put(key, 新 workflow 信息)
```

### 4.4 流式去重

复用后，checkpoint 的 `ui_chat_log` 包含**整段历史的 agent 消息**。
`_latest_agent_text()` 取“最后一条 agent 文本”仍可用，但要注意：
按 `agent_msg_count` 跳过旧消息，只发**本轮新增**的那条，避免把历史回答重新吐出来。

---

## 5. 风险与未知

| 风险 | 影响 | 缓解 |
|------|------|------|
| **追加消息帧格式未知**（核心） | 复用根本做不了 | Phase 0 spike 先验证；不行就走 Plan B |
| 账号绑定降低池的负载均衡 | 长对话固定压一个账号 | 账号挂了即回退；可对会话设并发上限 |
| 前缀指纹是启发式（改历史/分支会变） | 命中率下降 | 未命中只是回退，不影响正确性 |
| 同一会话并发请求串话 | 上下文错乱 | 每会话 Lock 串行化 |
| GitLab 侧 workflow 静默过期 | 复用报错 | 捕获并回退新建 |
| 内存会话无限增长 | OOM | TTL + LRU 上限 |

---

## 6. 实施阶段（含决策门）

### Phase 0 — 协议 spike（**决策门，先做**）
- 用 [research/](research/) 下的抓包脚本或一个临时脚本，对一个真实账号：
  建一个 chat workflow → 发首条消息 → 等到 `INPUT_REQUIRED` →
  **尝试在同一 workflow 上再发一条消息**（试 `startRequest` 再发 / 重连 WS / 其它帧），
  确认 GitLab 能在不重发历史的情况下续上上下文。
- **产出**：确认可行的追加帧格式，或结论“不可行”。
- **门**：不可行 → 放弃复用，直接做 Plan B（见 §8）收尾。
- 估时：0.5–1 天。

### Phase 1 — 会话存储 + key 派生 + 账号绑定（服务端）
- 新增 `session_store.py`（内存 + TTL + LRU + 每会话 Lock）。
- `_generate_text` 接入 key 派生与命中判断。估时：1 天。

### Phase 2 — `duo_ws_client.continue_chat()`
- 按 Phase 0 结论实现“向已有 workflow 追加消息并接收”。估时：1 天。

### Phase 3 — 流式正确性 + 回退
- `agent_msg_count` 去重；账号失效/workflow 过期/超时全部安全回退全量路径。估时：0.5–1 天。

### Phase 4 — 可观测 + 配置
- 指标：活跃会话数、复用命中率、回退率（接入 `/metrics`）。
- 配置开关：`session.reuse_enabled`、`ttl`、`max_sessions`（默认**关**，灰度开启）。估时：0.5 天。

### Phase 5 — 测试 + 文档
- 单测：key 派生、命中/未命中/回退、并发锁、去重、TTL 驱逐（均可用 Fake WS client，无网络）。
- 更新 README / PROTOCOL_ANALYSIS。估时：1 天。

**合计（Phase 0 通过后）：约 4–5.5 天。**

---

## 7. 收益估算

- 长对话（≥10 轮）输入 token/credits 约省 **40–60%**；越长省越多。
- 单轮/短对话基本无收益（也无损耗，回退路径等同现状）。
- 顺带：少建 workflow → 少打 GraphQL `createAiDuoWorkflow` → 首字节延迟略降。

---

## 8. Plan B（若 Phase 0 不可行 / 想先要个快速止血）

> ✅ **已实施（2026-06-20）**。配置项 `chat.max_history_turns` / `chat.max_history_chars`，
> 默认 0（不截断）。实现见 [server.py](server.py) `_truncate_history()`，文档见 README
> “Chat history truncation”。下文为原始设计说明。

**滑动窗口历史截断** —— 不依赖任何协议改动，半天可上：

- `_build_prompt_from_messages` 增加上限：只保留 system + 最近 K 轮 / 最多 M 字符，
  更早的历史丢弃或压缩成一句摘要提示。
- 配置：`chat.max_history_turns` / `max_history_chars`。
- 收益：把每轮输入从 O(全历史) 压到 O(窗口)，对超长对话立竿见影，**风险极低**。
- 代价：丢失很早的上下文（对多数“连续追问”场景可接受）。

> 建议：**无论 Phase 0 结论如何，Plan B 都值得先做**——它便宜、低风险、独立见效，
> 还能作为复用失败时的兜底（截断后再发，进一步降本）。

---

## 9. 建议

1. **先做 Phase 0 spike**（半天、决定性）——不验证协议就动手是最大的坑。
2. **同时先落地 Plan B 截断**（半天、稳赚）——立即降本，且是复用的安全网。
3. Phase 0 通过 → 按 Phase 1–5 实施完整复用；不通过 → 仅保留 Plan B 收尾。

— 完 —
