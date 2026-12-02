# pairwise-drag-out-export

## 领域

应用开发

## 主题

拖拽导出与临时文件生命周期

## 说明

临时文件按会话生命周期、覆盖按先复制后替换、结果按真实写入回报。

## 目录

- `desktop/__init__.py`
- `desktop/dragout.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_dragout.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
