#!/usr/bin/env python3
"""预置大小不同的只读冷盘归档录像（确定性伪数据，非敏感样例）。

用法：python3 seed_cold.py <冷盘目录> [文件MiB ...]
默认生成 4/8/16/32 MiB 四份，覆盖“单份超额 / 配额争用 / 排队”测试场景。
"""

import os
import sys

DEFAULT_SIZES_MIB = [4, 8, 16, 32]


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    target = argv[0] if len(argv) > 1 else "/cold"
    sizes = [int(x) for x in argv[1:]] or DEFAULT_SIZES_MIB
    os.makedirs(target, exist_ok=True)

    block = bytes((i * 73 + 17) % 256 for i in range(1024 * 1024))
    for idx, mib in enumerate(sizes, start=1):
        name = f"cam_gate_{idx:02d}_{mib:02d}MiB.dat"
        path = os.path.join(target, name)
        if os.path.isfile(path) and os.path.getsize(path) == mib * 1024 * 1024:
            print(f"skip {path} (already seeded)")
            continue
        with open(path, "wb") as fh:
            for i in range(mib):
                # 每块做轻微变化，避免全零文件看不出“读到一半”的位置。
                fh.write(bytes(b ^ ((i & 0xFF) if k % 4096 == 0 else 0)
                               for k, b in enumerate(block)))
        print(f"seeded {path} ({mib} MiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
