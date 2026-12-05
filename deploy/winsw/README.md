# Windows 节点服务的 WinSW 定义（参考形状 + 摘要）

这里的文件回答一个问题：**Windows 节点上的服务定义「该长什么样」**，并且这个形状是可校验的。

| 文件 | 作用 |
| --- | --- |
| `node-service.xml` | 参考定义模板：8 个占位符 + 参数/环境变量行位 |
| `SHA256SUMS` | 模板的 SHA-256 登记（sha256sum 格式，文件名相对本目录） |

## 它不是安装输入

真正的定义不手写、也不从本目录直接注册。`dfc-servicectl install` 在 Windows 上按同一结构渲染三份定义到
`<install_dir>\services\`（`dfc-nats.xml` / `dfc-worker.xml` / `dfc-report.xml`，见
`dfc/cli/servicectl.py:1574-1657`），再把 WinSW.exe 复制成同名 exe 放旁边，用固定 argv
`[<install_dir>\services\<id>.exe, <action>]` 驱动生命周期（`dfc/services/node/winsw.py:249`）。

本目录的模板是那份渲染结果的**契约参照**：外部交付、人工改动、或将来换渲染实现时，用它核对定义没有跑出约定。

## 校验

```bash
# 摘要与占位符自检（模板被改过就会报 os.target_unverified）
PYTHONIOENCODING=utf-8 python -c "from dfc.services.node import winsw; print(winsw.verify_template())"

# 校验一份现成的定义（注册前逐字段核对）
PYTHONIOENCODING=utf-8 python -c "
from pathlib import Path
from dfc.services.node import winsw
print(winsw.verify_service_xml(Path(r'C:\dfc-node\services\dfc-worker.xml').read_text(encoding='utf-8'), install_dir=r'C:\dfc-node', component='worker'))"
```

上面两条命令在本仓库的 Windows 环境未执行（当前无 Windows 节点可达），只作为可复制形态给出。

## 改模板的正确顺序

1. 改 `node-service.xml`（保持 8 个占位符都在；注释里不要写出占位符字面量，否则注释也会被替换）；
2. 重算摘要：`cd deploy/winsw && sha256sum node-service.xml > SHA256SUMS`；
3. 跑 `tests/unit/test_node_winrm.py`（摘要不符、占位符缺失、字段越界都有用例）；
4. 若改变了服务定义的语义（例如放开 `startmode`），同步 `dfc/services/node/winsw.py:273` 的
   `verify_service_xml` 与差异台账第 35 条。

摘要按**归一化换行后的文本**计算（`\r\n`/`\r` → `\n`），因此 Windows 检出与 Linux 检出算出的值一致——
钉的是内容，不是行尾。
