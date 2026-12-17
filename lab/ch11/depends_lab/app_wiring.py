# xr-know-026 收尾批整理稿：原实验副本随章收尾清理，本件由书稿代码清单逐字重建（内容=清单所载段）；重建日期 2026-12-17
async def exp_tenant_members_list_tenant_users(
    tenant_id: uuid.UUID = Depends(tenant_guard),
    params: PageParams = Depends(page_params),
    session: Session = Depends(db_session),
    status: TenantMemberStatus | None = None,
) -> TenantMembersListTenantUsers200Response:
    return await _MEMBERS.tenant_members_list_tenant_users(
        str(tenant_id), params.page, params.page_size, status
    )
