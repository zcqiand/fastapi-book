# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
"""E2 约束收紧: 关联表 tenant_member_role 补 (role_id, member_id) 组合唯一约束。

设计依据: 关联表主键为 (member_id, role_id), 反向列序的 (role_id, member_id) 组合唯一
为 role->member 反向检索提供覆盖索引, 并把配对唯一语义显式落成命名约束; 与既有单列
非唯一索引 idx_tenant_member_role_role_id 不重复(本约束是它的唯一性超集)。
升级前先以 SQL 验证存量数据无冲突(见演练实录 validation 段), downgrade 精确删除本约束。
"""

revision = "c17e2_member_role_pair_uk"
down_revision = "c17e1_app_tenant_status_idx"
branch_labels = None
depends_on = None

from alembic import op


def upgrade() -> None:
    op.create_unique_constraint(
        "uk_tenant_member_role_role_member",
        "tenant_member_role",
        ["role_id", "member_id"],
    )


def downgrade() -> None:
    op.drop_constraint(
        "uk_tenant_member_role_role_member",
        "tenant_member_role",
        type_="unique",
    )
