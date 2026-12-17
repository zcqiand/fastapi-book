# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
"""E1 索引补建: tenant_application 增加 (tenant_id, status) 组合检索索引。

设计依据: 冻结 tag 基线中 tenant_application 只有 idx_tenant_application_client_id(client_id)
与 uk_tenant_client(tenant_id, client_id) 两个索引。按租户维度过滤应用状态的检索路径没有
普通索引覆盖——uk_tenant_client 虽以 tenant_id 为前导列, 但绑定唯一语义, 不应让常规检索
依赖唯一约束的索引; 故增量补建非唯一组合索引, downgrade 精确删除本索引。
"""

revision = "c17e1_app_tenant_status_idx"
down_revision = None
branch_labels = None
depends_on = None

from alembic import op


def upgrade() -> None:
    op.create_index(
        "idx_tenant_application_tenant_status",
        "tenant_application",
        ["tenant_id", "status"],
    )


def downgrade() -> None:
    op.drop_index(
        "idx_tenant_application_tenant_status",
        table_name="tenant_application",
    )
