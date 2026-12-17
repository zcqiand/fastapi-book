# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
"""ch17 迁移演练环境: 目标 metadata 指向冻结 tag 实体 Base。"""

import sys
from pathlib import Path

# 保证 alembic 子命令能导入 checkout 副本内的实体模块
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from alembic import context
from sqlalchemy import engine_from_config

from saas_identity_platform_fastapi.entities import Base

# 迁移目标 = 冻结 tag 实体的 Base.metadata, autogenerate 比对即以此为准
target_metadata = Base.metadata
