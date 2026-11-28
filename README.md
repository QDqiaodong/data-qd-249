# Negotiating HTTP Origin

为读取静态资源的 HTTP 客户端选择实际传输表示。对接点是 `EncodingOrigin` 和它的 `GET` / `HEAD` 请求；同一路径可发送 gzip 或 identity，返回与所选表示对应的 Content-Length，设置 `Vary: Accept-Encoding`。演示走真实回环 HTTP，不访问公网。

支持多个 Accept-Encoding 字段、通配符和 q 权重。缺省或空头回退 identity；identity 未显式指定时取默认权重 1（明确的通配禁用除外）；最高权重优先，同权时只有达到字节阈值才选 gzip。客户端拒绝 identity 时，不会因资源太小而违背编码限制。两种表示均不可用返回 406；本实现将重复编码项、越界权重及无法解析的头视作 400。

服务以内存中已知静态内容为边界，只实现 gzip 和 identity，不提供编码缓存、条件读取、区段读取、代理或生产部署能力。

## 可在线交接的制品发布

构造时成对传入 `publication_path` 与 `publication_dir` 即可在静态 `resources` 之外增加一个发布路径（最多一个，不与静态路径冲突、不带查询或片段；未成对、格式不符或冲突会在构造期拒绝）。未启用时调用 `publish` 抛出 `RuntimeError`；启用后首次成功发布前该路径返回 404。

```python
from http_encoding import EncodingOrigin

with EncodingOrigin(
    ("127.0.0.1", 0),
    {"/asset": ("text/plain", b"static asset\n")},
    publication_path="/release/artifact",
    publication_dir="/var/tmp/origin-work",   # 调用方预先创建的专用目录
) as origin:
    # source 是不可回读的二进制读取对象；expected_size 为 0~32 MiB 的精确字节数
    origin.publish(source, expected_size=n)   # 成功返回 None，新制品立即可下载
```

发布时服务按 1~256 KiB 分块读取来源，同时流式写入工作目录中的 identity 与 gzip 两个正文文件；进程不会为一次发布或下载在内存中保留完整制品，下载时同样按块从文件流式发送。响应类型为 `application/octet-stream`，沿用同一套 Accept-Encoding 协商（阈值按原始长度计算），带 `Vary: Accept-Encoding` 与所选表示的准确 `Content-Length`，不使用 chunked；HEAD 与 GET 的表示头一致且 HEAD 无正文。

失败处理：

- `expected_size` 不是 0~32 MiB 的非布尔整数，或来源实际短报、长报，抛出 `ValueError`；
- 来源读取或工作目录 I/O 失败抛出 `OSError`（包括来源在确认 EOF 的下一次读取上失败）；
- 任何失败都不会替换当前制品，候选正文文件会被删除；成功发布后旧制品仍可供已在途的请求读完，全部在途请求结束后自动回收，不随发布次数积累。

请求在开始时固定一份已成功发布的制品，因此响应头与正文始终来自同一版本；下一版发布成功后，新连接立即拿到新版，无需等待旧下载结束。制品不要求跨进程重开保留，`server_close()` 会在请求结束后释放本实例的工作数据。

## 可选的出站额度窗口

构造时传入 `delivery_quotas`（1～64 个整数，每个为 0～1 MiB 的当轮正文额度）即可开启出站额度模式；不传时所有原有接口、下载与发布行为完全不变。轮次不挂实际时间、不自动推进：运维方在轮间串行调用控制接口，`advance_round()` 一次只结算一轮。运维承诺（带票据的预留下载）与无票据普通 GET 的 HTTP 正文共用同一份额度，按真正写出的前缀结算，未用额度不累积。

```python
from http_encoding import (
    EncodingOrigin, ReservationRequest, TICKET_HEADER)

origin = EncodingOrigin(
    ("127.0.0.1", 0),
    {"/note": ("text/plain", b"XYZ")},
    publication_path="/release/artifact",
    publication_dir="/var/tmp/origin-work",
    delivery_quotas=[4, 4, 4, 4])          # 四轮，每轮 4 个正文字节

# 1) 原子预留一个非空批次（最多 8 项），按预留时确定的表示计算线上长度。
#    只接受尚未推进的轮次；合法但共同额度不可行时整批拒绝，不留任何票据。
tickets = origin.delivery.reserve_batch([
    ReservationRequest("/release/artifact", "identity",
                       earliest_round=2, latest_round=4),
    ReservationRequest("/note", "identity", 2, 2),
])

# 2) 接收端在最早发送轮之前，用真实 GET 携带一次性票据接入。
#    成功时只返回表示头并建立下载，正文不提前发送。
conn.request("GET", "/release/artifact",
             headers={TICKET_HEADER: tickets[0]})

# 3) 运维在轮间等待所有接入完成（确定性同步，不靠睡眠），再逐轮推进。
origin.delivery.synchronize()
report = origin.delivery.advance_round()
for row in report.transfers:
    print(row.key, row.bytes_written, row.reason)   # 当轮实写字节与终止原因
```

控制面约定：

- 预留入参用 `ReservationRequest(path, coding, earliest_round, latest_round)`，轮次为从 1 开始、两端包含的整数。资源/编码/轮次非法或表示为空抛 `ValueError`；超过单批 8 项、同窗最多 8 个未终止承诺或累计 32 张票据抛 `WindowLimitError`；输入合法但剩余承诺与新批次无法在各自窗口和共同额度内送完抛 `QuotaInfeasibleError`，此时旧承诺与额度完全不变。可行性用最早截止优先（EDF）贪心判定。
- 每张票据是窗口内唯一、一次性的下载凭证，请求头名为 `X-Delivery-Ticket`。路径不符、协商编码与票据编码不符、票据不存在/过期/已接入/已终止均返回 `409`，不会降级成普通下载，也不消耗有效票据；未知路径（404）与协商失败（400/406）仍按原规则优先处理。带票据的 HEAD 一律 `409` 且不接入、不扣额度；不带票据的 HEAD 与原源站一致。
- 到最早发送轮仍未接入的承诺自动失效（`expired`），当轮额度立即可用。轮间可 `cancel_ticket(ticket)` 取消（含已接入下载）；重复取消或取消已终止票据不改变额度，此前已写出的字节不返还。
- 无票据成功 GET 是使用余量的普通下载，只支持一个同时在途；第二个在途请求以及窗口结束后的新普通 GET 返回 `409`。普通下载在仍能兑现全部剩余承诺的前提下，每轮拿到可安全提供的**最大**字节数；零字节正文立即完成。
- 每轮返回的 `RoundReport` 给出每个下载当轮 `bytes_written`、累计 `total_sent` 与终止原因：`completed`（正常完成）、`transport-failed`（传输报错或无正向进展）、`cancelled`、`expired`、`window-exhausted`（普通下载窗口耗尽）。已发出 200 与准确 `Content-Length` 后若传输失败，客户端读到短正文后连接结束，服务端不会伪装成成功；当轮未写出的额度在**本轮**继续分给其他可写下载。
- 发布路径的票据固定预留时已成功发布的那一版表示（含独立引用计数，请求结束后按原保证回收）；窗口内的发布正文按块从文件读取，单次暂存不超过 256 KiB，不复制整份制品。

调用方处理建议：

- 收到 `QuotaInfeasibleError`：不要重试同一批次；放宽某些 `latest_round`、缩小批次或改用其他窗口后再预留，已签发的旧票据依然有效。
- 收到 `WindowLimitError` / `ValueError`：前者是规模上限，后者是输入或资源本身无效，均无副作用，可修正参数后重试。
- 票据状态出现 `transport-failed`：已写出的前缀已扣账且不会重发；如需补送，先用新的确定表示重新预留一张票据，再通知接收端用新票据接入。
- 普通下载以 `window-exhausted` 结束时响应正文短于 `Content-Length`，客户端应把它视为未完成的前缀而非完整资源。

## 本地运行

Python 3.9+，仅标准库；演示资源为自制文本与分块生成的随机字节。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
python3 demo.py --publication
python3 demo.py --delivery-window
```

`demo.py --publication` 在真实回环 HTTP 上演示完整交接：32 MiB 制品 A 的 gzip GET 收到响应头后暂停消费（由套接字背压维持，不靠睡眠猜测），期间一次在 EOF 确认读取处抛 `OSError` 的 B 发布失败且候选被回收，随后 B 正常发布并在另一连接以 identity 完整下载，原连接恢复后读完旧版 A 的 gzip 正文；脚本打印失败后的实际响应、两次下载结果与进程峰值 RSS 增量（上限 12 MiB），并以独立重生成的源数据核对摘要与长度。

可核对：允许 gzip 时服务通过 HTTP 送出可解码为原文的压缩字节并带 Vary；客户端同时拒绝两种可用表示时收到 406。

协议参考：[RFC 9110 §12.5.3 / §12.5.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.3)。编码权重回退及格式报错策略见上文，不声称实现全部 HTTP 协商能力。
