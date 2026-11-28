# Negotiating HTTP Origin

为读取静态资源的 HTTP 客户端选择实际传输表示。对接点是 `EncodingOrigin` 和它的 `GET` / `HEAD` 请求；同一路径可发送 gzip 或 identity，返回与所选表示对应的 Content-Length，设置 `Vary: Accept-Encoding`。演示走真实回环 HTTP，不访问公网。

支持多个 Accept-Encoding 字段、通配符和 q 权重。缺省或空头回退 identity；identity 未显式指定时取默认权重 1（明确的通配禁用除外）；最高权重优先，同权时只有达到字节阈值才选 gzip。客户端拒绝 identity 时，不会因资源太小而违背编码限制。两种表示均不可用返回 406；本实现将重复编码项、越界权重及无法解析的头视作 400。

服务以内存中已知静态内容为边界，只实现 gzip 和 identity，不提供流式编码、编码缓存、条件读取、区段读取、代理或生产部署能力。

## 本地运行

Python 3.9+，仅标准库；演示资源为自制文本。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
```

可核对：允许 gzip 时服务通过 HTTP 送出可解码为原文的压缩字节并带 Vary；客户端同时拒绝两种可用表示时收到 406。

协议参考：[RFC 9110 §12.5.3 / §12.5.5](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.3)。编码权重回退及格式报错策略见上文，不声称实现全部 HTTP 协商能力。
