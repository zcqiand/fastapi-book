# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
"""E3 字段级演进: sys_user 增加 nullable 备注列 remark。

设计依据: 中性实验语义——nullable、无默认值、不参与任何业务规则, 只为演示字段级
演进的增量/回退路径; downgrade 精确删除该列。
"""

revision = "c17e3_sys_user_remark_col"
down_revision = "c17e2_member_role_pair_uk"
branch_labels = None
depends_on = None

import sqlalchemy as sa
from alembic import op


def upgrade() -> None:
    op.add_column("sys_user", sa.Column("remark", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("sys_user", "remark")
