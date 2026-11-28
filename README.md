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

## 本地运行

Python 3.9+，仅标准库；演示资源为自制文本与分块生成的随机字节。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
python3 demo.py --publication
```

`demo.py --publication` 在真实回环 HTTP 上演示完整交接：32 MiB 制品 A 的 gzip GET 收到响应头后暂停消费（由套接字背压维持，不靠睡眠猜测），期间一次在 EOF 确认读取处抛 `OSError` 的 B 发布失败且候选被回收，随后 B 正常发布并在另一连接以 identity 完整下载，原连接恢复后读完旧版 A 的 gzip 正文；脚本打印失败后的实际响应、两次下载结果与进程峰值 RSS 增量（上限 12 MiB），并以独立重生成的源数据核对摘要与长度。

可核对：允许 gzip 时服务通过 HTTP 送出可解码为原文的压缩字节并带 Vary；客户端同时拒绝两种可用表示时收到 406。

协议参考：[RFC 9110 §12.5.3 / §12.5.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.3)。编码权重回退及格式报错策略见上文，不声称实现全部 HTTP 协商能力。
